/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.sql.execution.aggregate

import scala.collection.mutable

import org.apache.spark.QueryContext
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, BuildSide, JoinSelectionHelper}
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans.{Inner, LeftAnti, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, TreePatternBits}
import org.apache.spark.sql.catalyst.trees.TreePattern._
import org.apache.spark.sql.execution.aggregate.PartialAggregationEstimator.{canGroupIdenticalRows, canSpeculateSmallCount, isExpandingJoin, shouldReduce}
import org.apache.spark.sql.types._

/**
 * A partition-local partial aggregation pushed below a join. Its output columns are explicit
 * logical attributes so AQE can replace an exchange over this node with a query stage of the
 * exact same schema.
 */
private[sql] case class PartialAggregate(
    groupingExpressions: Seq[Attribute],
    aggregateFunctions: Seq[AggregateFunction],
    filters: Seq[Option[Expression]],
    resultExpressions: Seq[Attribute],
    child: LogicalPlan) extends UnaryNode {
  override def output: Seq[Attribute] = resultExpressions
  override def producedAttributes: AttributeSet =
    AttributeSet(resultExpressions.drop(groupingExpressions.length))
  override def maxRows: Option[Long] = child.maxRows
  override def maxRowsPerPartition: Option[Long] = child.maxRowsPerPartition

  override def stats: Statistics = {
    // Partitions can contain disjoint keys or bypass aggregation. Estimate no row reduction so
    // join selection does not turn a shuffle join into a broadcast join from an unverified drop.
    val input = child.stats
    val inputRowSize = EstimationUtils.getSizePerRow(child.output, input.attributeStats)
    val outputAttrStats = EstimationUtils.getOutputMap(input.attributeStats, output)
    val outputRowSize = EstimationUtils.getSizePerRow(output, outputAttrStats)
    val scaledSize = if (inputRowSize > 0) {
      input.sizeInBytes * outputRowSize / inputRowSize
    } else {
      input.sizeInBytes
    }
    input.copy(
      sizeInBytes = input.sizeInBytes.max(scaledSize).max(1L),
      attributeStats = outputAttrStats,
      isRuntime = false)
  }

  override protected def withNewChildInternal(newChild: LogicalPlan): PartialAggregate =
    copy(child = newChild)
}

/**
 * Pushes partition-local partial aggregation below shuffle or expanding equi-joins using two
 * narrow, composable rewrites:
 *  - Same-side pushdown: collapses rows on the single branch that owns all `COUNT` and
 *    integral/decimal `SUM` arguments, descending through non-expanding broadcast joins and
 *    nested shuffle joins while preserving ANSI overflow and expression error semantics.
 *  - Opposite-side multiplicity counting: collapses identical rows on a side disjoint from all
 *    `SUM` arguments of an inner equi-join into a local count consumed above the join.
 */
object PushPartialAggregationThroughJoin
  extends Rule[LogicalPlan]
  with AliasHelper
  with PredicateHelper
  with JoinSelectionHelper {

  private sealed trait PushedBuffer {
    def keepOuterFilter: Boolean
  }

  private case class PushedCount(
      countAttr: Attribute,
      keepOuterFilter: Boolean) extends PushedBuffer

  private case class PushedIntegralSum(
      sumAttr: Attribute,
      isEmptyAttr: Option[Attribute],
      keepOuterFilter: Boolean) extends PushedBuffer

  private case class PushedDecimalSum(
      sumAttr: Attribute,
      isEmptyAttr: Attribute,
      keepOuterFilter: Boolean) extends PushedBuffer

  private case class SameSidePush(
      buffers: Map[Expression, PushedBuffer],
      orderedAttrs: Seq[Attribute])

  private case class PushOutcome(
      plan: LogicalPlan,
      sameSide: Option[SameSidePush] = None,
      multiplicity: Option[Attribute] = None) {
    def addedAttrs: Seq[Attribute] =
      sameSide.toSeq.flatMap(_.orderedAttrs) ++ multiplicity.toSeq
  }

  // Matches a Join optionally wrapped by an attribute-only Project.
  private object AttrProjectJoin {
    def unapply(plan: LogicalPlan): Option[(Option[Seq[Attribute]], Join)] = plan match {
      case Project(projList, j: Join) if projList.forall(_.isInstanceOf[Attribute]) =>
        Some((Some(projList.map(_.asInstanceOf[Attribute])), j))
      case j: Join => Some((None, j))
      case _ => None
    }
  }

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.pushPartialAggregationThroughJoinEnabled || !conf.useHashAggregation ||
        plan.isStreaming || plan.isInstanceOf[Subquery] ||
        !plan.containsAllPatterns(AGGREGATE, JOIN)) {
      return plan
    }

    val protectedPlans = collectProtectedDppPlans(plan)
    traverseNonDpp(plan, _.containsAllPatterns(AGGREGATE, JOIN)) {
      case a @ Aggregate(_, _, j: Join, _) =>
        rewrite(a, j, None, protectedPlans).getOrElse(a)
      case a @ Aggregate(_, _, p @ Project(_, j: Join), _) =>
        rewrite(a, j, Some(p), protectedPlans).getOrElse(a)
    }
  }

  // ===============================================================================================
  // 1. DPP build-plan protection & non-DPP traversal
  // ===============================================================================================

  private def collectProtectedDppPlans(plan: LogicalPlan): Set[LogicalPlan] = {
    if (!conf.exchangeReuseEnabled || !plan.containsPattern(DYNAMIC_PRUNING_SUBQUERY)) {
      return Set.empty
    }
    val result = mutable.HashSet.empty[LogicalPlan]
    def protect(p: LogicalPlan): Unit = {
      if (result.add(withoutDppFilters(p).canonicalized)) {
        p.subqueries.foreach(protect)
        p.children.foreach(protect)
      }
    }
    plan.foreachWithSubqueriesAndPruning(_.containsPattern(DYNAMIC_PRUNING_SUBQUERY)) {
      case Filter(cond, _) if cond.containsPattern(DYNAMIC_PRUNING_SUBQUERY) =>
        splitConjunctivePredicates(cond).foreach {
          case dpp: DynamicPruningSubquery =>
            protect(dpp.buildQuery)
            dpp.usableBroadcastValueProjection.foreach(proj => protect(proj.sourcePlan))
          case _ =>
        }
      case _ =>
    }
    result.toSet
  }

  private def withoutDppFilters(plan: LogicalPlan): LogicalPlan = {
    if (!plan.containsPattern(DYNAMIC_PRUNING_SUBQUERY)) {
      plan
    } else {
      plan.transformUpWithPruning(_.containsPattern(DYNAMIC_PRUNING_SUBQUERY)) {
        case f @ Filter(condition, child)
            if condition.containsPattern(DYNAMIC_PRUNING_SUBQUERY) =>
          val conjuncts = splitConjunctivePredicates(condition)
          val kept = conjuncts.filterNot(_.isInstanceOf[DynamicPruningSubquery])
          if (kept.size == conjuncts.size) {
            f
          } else {
            kept.reduceOption(And).map(Filter(_, child)).getOrElse(child)
          }
      }
    }
  }

  private def traverseNonDpp(
      plan: LogicalPlan,
      cond: TreePatternBits => Boolean)(
      f: PartialFunction[LogicalPlan, LogicalPlan]): LogicalPlan = {
    plan.transformUpWithPruning(cond) { case p =>
      val rewrittenSubqueries = p.transformExpressionsDownWithPruning(t =>
          t.containsPattern(PLAN_EXPRESSION) && cond(t)) {
        case dpp: DynamicPruningSubquery => dpp
        case e: PlanExpression[LogicalPlan @unchecked] =>
          val newSubPlan = traverseNonDpp(e.plan, cond)(f)
          if (newSubPlan ne e.plan) e.withNewPlan(newSubPlan) else e
      }
      f.applyOrElse(rewrittenSubqueries, identity[LogicalPlan])
    }
  }

  // ===============================================================================================
  // 2. Per-Aggregate join-tree pushdown
  // ===============================================================================================

  private def rewrite(
      agg: Aggregate,
      topJoin: Join,
      topProject: Option[Project],
      protectedPlans: Set[LogicalPlan]): Option[Aggregate] = {
    if (agg.isStreaming || !agg.expressions.forall(safeToRepeat) ||
        !topProject.forall(_.projectList.forall(safeToRepeat)) ||
        hasPartialAggregateInJoinTree(topJoin)) {
      return None
    }

    val rawAggs = agg.aggregateExpressions.flatMap(_.collect { case ae: AggregateExpression => ae })
    if (rawAggs.isEmpty) {
      return None
    }
    val aliasMap = topProject.map(p => getAliasMap(p.projectList)).getOrElse(AttributeMap.empty)
    val distinctRawAggs = rawAggs.distinctBy(_.canonicalized)
    val expandedAggs = distinctRawAggs.map { ae =>
      ae.canonicalized -> replaceAlias(ae, aliasMap).asInstanceOf[AggregateExpression]
    }.toMap

    val canPushSameSide = expandedAggs.values.forall(supportsSameSide)
    val canPushCount = expandedAggs.values.forall(supportsMultiplicity)
    if (!canPushSameSide && !canPushCount) {
      return None
    }

    new AggRewriter(
      agg, topJoin, topProject, aliasMap, distinctRawAggs, expandedAggs,
      canPushSameSide, canPushCount, protectedPlans).run()
  }

  private final class AggRewriter(
      agg: Aggregate,
      topJoin: Join,
      topProject: Option[Project],
      aliasMap: AttributeMap[Alias],
      distinctRawAggs: Seq[AggregateExpression],
      expandedAggs: Map[Expression, AggregateExpression],
      canPushSameSide: Boolean,
      canPushCount: Boolean,
      protectedPlans: Set[LogicalPlan]) {

    private val sumInputs = AttributeSet.fromAttributeSets(expandedAggs.values.collect {
      case AggregateExpression(s: Sum, _, _, _, _) => s.references
    })
    private val aggValueRefs = AttributeSet.fromAttributeSets(
      expandedAggs.values.map(_.aggregateFunction.references))
    private val nonAggRefs = AttributeSet.fromAttributeSets(
      agg.groupingExpressions.map(e => replaceAlias(e, aliasMap).references) ++
        agg.aggregateExpressions.map { e =>
          val stripped = e.transformDown { case _: AggregateExpression => Literal(1) }
          replaceAlias(stripped, aliasMap).references
        })

    def run(): Option[Aggregate] = {
      pushJoinTree(
        topJoin,
        parentNeeded = nonAggRefs,
        allowStop = false,
        allowSameSide = canPushSameSide,
        allowCount = canPushCount).map { outcome =>
        val input = topProject.fold[LogicalPlan](outcome.plan) { p =>
          val kept = p.projectList.filter(_.references.subsetOf(outcome.plan.outputSet))
          p.copy(projectList = (kept ++ outcome.addedAttrs).distinctBy(_.exprId),
            child = outcome.plan)
        }
        val results = agg.aggregateExpressions.map { e =>
          e.transformUp {
            case rawAe: AggregateExpression =>
              rewriteAggregateExpr(rawAe, expandedAggs(rawAe.canonicalized),
                outcome.sameSide, outcome.multiplicity)
          }.asInstanceOf[NamedExpression]
        }
        agg.copy(aggregateExpressions = results, child = input)
      }
    }

    private def pushJoinTree(
        plan: LogicalPlan,
        parentNeeded: AttributeSet,
        allowStop: Boolean,
        allowSameSide: Boolean,
        allowCount: Boolean): Option[PushOutcome] = {
      if (isProtected(plan)) {
        return None
      }

      val (wrapperProj, join) = plan match {
        case AttrProjectJoin(proj, j) if isEligibleJoin(j) => (proj, j)
        case _ =>
          return if (allowStop && allowSameSide) tryBuildSameSide(plan, parentNeeded) else None
      }

      val buildSide = getBroadcastHashJoinBuildSide(join, conf)
      val isExpanding = isExpandingJoin(join)
      val isBoundary = buildSide.isEmpty || isExpanding
      val leftIsBuild = buildSide.contains(BuildLeft)
      val rightIsBuild = buildSide.contains(BuildRight)

      val joinCondRefs = join.condition.map(_.references).getOrElse(AttributeSet.empty)
      val leftNeeded = (parentNeeded ++ joinCondRefs).intersect(join.left.outputSet)
      val rightNeeded = (parentNeeded ++ joinCondRefs).intersect(join.right.outputSet)

      val canDescendLeft = !leftIsBuild
      val canDescendRight = join.joinType == Inner && !rightIsBuild
      val leftSame = allowSameSide && canDescendLeft && sameSideAllowedOn(join.left)
      val rightSame = allowSameSide && canDescendRight && sameSideAllowedOn(join.right)

      val (leftOutcome, rightOutcome) = (leftSame, rightSame) match {
        case (true, false) =>
          // Single same-side branch (left): check opposite-side PartialCount at the outermost
          // boundary first so an inner join cannot preempt multiplicity from an outer fanout side.
          val rightCount = Option.when(
            join.joinType == Inner && isBoundary && allowCount && (!rightIsBuild || isExpanding))(
            tryBuildCount(join.right, join.left, buildSide.isEmpty)).flatten
          val leftRes = pushJoinTree(
            join.left, leftNeeded, allowStop = isBoundary,
            allowSameSide = true, allowCount = allowCount && rightCount.isEmpty)
          (leftRes, rightCount)

        case (false, true) =>
          // Single same-side branch (right), symmetric to the left case above.
          val leftCount = Option.when(
            join.joinType == Inner && isBoundary && allowCount && (!leftIsBuild || isExpanding))(
            tryBuildCount(join.left, join.right, buildSide.isEmpty)).flatten
          val rightRes = pushJoinTree(
            join.right, rightNeeded, allowStop = isBoundary,
            allowSameSide = true, allowCount = allowCount && leftCount.isEmpty)
          (leftCount, rightRes)

        case (true, true) =>
          // Pure COUNT(*) on an inner shuffle/expanding join: both sides can accept same-side.
          val leftRes = pushJoinTree(
            join.left, leftNeeded, allowStop = isBoundary,
            allowSameSide = true, allowCount = allowCount)
          if (leftRes.exists(_.sameSide.isDefined)) {
            val rightCount = Option.when(allowCount && leftRes.forall(_.multiplicity.isEmpty))(
              tryBuildCount(join.right, join.left, buildSide.isEmpty)).flatten
            (leftRes, rightCount)
          } else {
            val rightRes = pushJoinTree(
              join.right, rightNeeded, allowStop = isBoundary,
              allowSameSide = true,
              allowCount = allowCount && leftRes.forall(_.multiplicity.isEmpty))
            val leftCount = Option.when(
              leftRes.isEmpty && allowCount && rightRes.forall(_.multiplicity.isEmpty))(
              tryBuildCount(join.left, join.right, buildSide.isEmpty)).flatten
            (leftRes.orElse(leftCount), rightRes)
          }

        case (false, false) =>
          // No same-side candidate below this join: either count one side at a boundary or
          // continue down a non-expanding BHJ probe side looking for a deeper count candidate.
          if (join.joinType == Inner && isBoundary && allowCount) {
            tryCountOneSide(
              join, !leftIsBuild || isExpanding, !rightIsBuild || isExpanding, buildSide.isEmpty)
          } else if (!isBoundary && allowCount) {
            val leftRes = Option.when(canDescendLeft)(
              pushJoinTree(join.left, leftNeeded, allowStop = false,
                allowSameSide = false, allowCount = true)).flatten
            val rightRes = Option.when(canDescendRight && leftRes.forall(_.multiplicity.isEmpty))(
              pushJoinTree(join.right, rightNeeded, allowStop = false,
                allowSameSide = false, allowCount = true)).flatten
            (leftRes, rightRes)
          } else {
            (None, None)
          }
      }

      rebuildJoin(join, wrapperProj, buildSide, leftOutcome, rightOutcome).orElse {
        if (allowStop && allowSameSide) tryBuildSameSide(plan, parentNeeded) else None
      }
    }

    private def tryCountOneSide(
        join: Join,
        canCountLeft: Boolean,
        canCountRight: Boolean,
        isShuffleJoin: Boolean): (Option[PushOutcome], Option[PushOutcome]) = {
      val preferLeft = canCountLeft &&
        (!canCountRight || join.left.stats.sizeInBytes <= join.right.stats.sizeInBytes)
      if (preferLeft) {
        val leftRes = tryBuildCount(join.left, join.right, isShuffleJoin)
        val rightRes = Option.when(leftRes.isEmpty && canCountRight)(
          tryBuildCount(join.right, join.left, isShuffleJoin)).flatten
        (leftRes, rightRes)
      } else if (canCountRight) {
        val rightRes = tryBuildCount(join.right, join.left, isShuffleJoin)
        val leftRes = Option.when(rightRes.isEmpty && canCountLeft)(
          tryBuildCount(join.left, join.right, isShuffleJoin)).flatten
        (leftRes, rightRes)
      } else {
        (None, None)
      }
    }

    private def rebuildJoin(
        join: Join,
        wrapperProj: Option[Seq[Attribute]],
        buildSide: Option[BuildSide],
        leftOutcome: Option[PushOutcome],
        rightOutcome: Option[PushOutcome]): Option[PushOutcome] = {
      def attempt(lOpt: Option[PushOutcome], rOpt: Option[PushOutcome]): Option[PushOutcome] = {
        if (lOpt.isEmpty && rOpt.isEmpty) {
          return None
        }
        val newJoin = join.copy(
          left = lOpt.map(_.plan).getOrElse(join.left),
          right = rOpt.map(_.plan).getOrElse(join.right))
        if (!preservesBroadcast(join, newJoin)) {
          return None
        }
        val sameSide = lOpt.flatMap(_.sameSide).orElse(rOpt.flatMap(_.sameSide))
        val mult = lOpt.flatMap(_.multiplicity).orElse(rOpt.flatMap(_.multiplicity))
        val added = sameSide.toSeq.flatMap(_.orderedAttrs) ++ mult.toSeq
        val wrapped = wrapperProj match {
          case Some(origAttrs) =>
            val kept = (origAttrs.filter(newJoin.outputSet.contains) ++ added).distinctBy(_.exprId)
            if (kept == newJoin.output) newJoin else Project(kept, newJoin)
          case None => newJoin
        }
        Some(PushOutcome(wrapped, sameSide, mult))
      }

      attempt(leftOutcome, rightOutcome).orElse {
        if (leftOutcome.isDefined && rightOutcome.isDefined) {
          buildSide match {
            case Some(BuildLeft) => attempt(None, rightOutcome)
            case Some(BuildRight) => attempt(leftOutcome, None)
            case None => attempt(leftOutcome, None).orElse(attempt(None, rightOutcome))
          }
        } else {
          None
        }
      }
    }

    private def tryBuildSameSide(side: LogicalPlan, needed: AttributeSet): Option[PushOutcome] = {
      if (isProtected(side) || side.isInstanceOf[PartialAggregate] ||
          side.isInstanceOf[Aggregate] || !sameSideAllowedOn(side)) {
        return None
      }
      val keys = side.output.filter(needed.contains).distinctBy(_.exprId)
      if (!canGroupIdenticalRows(keys) || !shouldReduce(Some(side), keys, conf)) {
        return None
      }

      val partialFns = mutable.ArrayBuffer.empty[AggregateFunction]
      val partialFilters = mutable.ArrayBuffer.empty[Option[Expression]]
      val bufferAttrs = mutable.ArrayBuffer.empty[Attribute]
      val bufferMap = mutable.HashMap.empty[Expression, PushedBuffer]

      distinctRawAggs.foreach { rawAe =>
        val key = rawAe.canonicalized
        val expandedAe = expandedAggs(key)
        val filterOnSide = expandedAe.filter.exists(_.references.subsetOf(side.outputSet))
        val pushedFilter = if (filterOnSide) expandedAe.filter else None
        val keepOuterFilter = expandedAe.filter.isDefined && !filterOnSide

        val (fn, attrs, buffer) = buildPartialAggSpec(expandedAe.aggregateFunction, keepOuterFilter)
        partialFns += fn
        partialFilters += pushedFilter
        bufferAttrs ++= attrs
        bufferMap += key -> buffer
      }

      val aggBufferAttrs = partialFns.flatMap(_.aggBufferAttributes).toSeq
      if (!Aggregate.supportsHashAggregate(aggBufferAttrs, keys)) {
        return None
      }
      val orderedAttrs = bufferAttrs.toSeq
      val partialNode = PartialAggregate(
        groupingExpressions = keys,
        aggregateFunctions = partialFns.toSeq,
        filters = partialFilters.toSeq,
        resultExpressions = keys ++ orderedAttrs,
        child = side)
      Some(PushOutcome(
        plan = partialNode,
        sameSide = Some(SameSidePush(bufferMap.toMap, orderedAttrs))))
    }

    private def tryBuildCount(
        side: LogicalPlan,
        otherSide: LogicalPlan,
        isShuffleJoin: Boolean): Option[PushOutcome] = {
      if (!canPushCount || isProtected(side) || side.isInstanceOf[PartialAggregate] ||
          side.isInstanceOf[Aggregate] || sumInputs.intersect(side.outputSet).nonEmpty) {
        return None
      }
      val keys = side.output.distinctBy(_.exprId)
      val allowSmallNoStats = canSpeculateSmallCount(side, otherSide, isShuffleJoin, conf)
      if (!canGroupIdenticalRows(keys) ||
          !shouldReduce(Some(side), keys, conf, allowNoStatsFallback = allowSmallNoStats)) {
        return None
      }
      val countAttr = AttributeReference("multiplicity", LongType, nullable = false)()
      val partialNode = PartialAggregate(
        groupingExpressions = keys,
        aggregateFunctions = Seq(Count(Literal(1))),
        filters = Seq(None),
        resultExpressions = keys :+ countAttr,
        child = side)
      Some(PushOutcome(plan = partialNode, multiplicity = Some(countAttr)))
    }

    private def isProtected(p: LogicalPlan): Boolean =
      protectedPlans.nonEmpty && protectedPlans.contains(withoutDppFilters(p).canonicalized)

    private def isEligibleJoin(join: Join): Boolean = join match {
      case ExtractEquiJoinKeys(Inner | LeftSemi | LeftAnti, _, _, _, _, _, _, _) =>
        !join.isStreaming && join.condition.forall(safeToRepeat) &&
          !join.children.exists(_.isInstanceOf[PartialAggregate])
      case _ => false
    }

    private def sameSideAllowedOn(side: LogicalPlan): Boolean =
      canPushSameSide && aggValueRefs.subsetOf(side.outputSet) &&
        expandedAggs.values.forall { ae =>
          ae.filter.forall { f =>
            (f.references.subsetOf(side.outputSet) && canEvaluateBeforeJoin(f)) ||
              f.references.intersect(side.outputSet).isEmpty
          }
        }

    private def preservesBroadcast(oldJoin: Join, newJoin: Join): Boolean = {
      (getBroadcastHashJoinBuildSide(oldJoin, conf),
        getBroadcastHashJoinBuildSide(newJoin, conf)) match {
        case (Some(_), None) => false
        case (None, Some(BuildLeft)) => !isProtected(oldJoin.right)
        case (None, Some(BuildRight)) => !isProtected(oldJoin.left)
        case (Some(oldSide), Some(newSide)) if oldSide != newSide =>
          val oldBuild = if (oldSide == BuildLeft) oldJoin.left else oldJoin.right
          !isProtected(oldBuild)
        case _ => true
      }
    }
  }

  // ===============================================================================================
  // 3. Aggregate expression splitting, rewriting & ANSI totality checks
  // ===============================================================================================

  private def buildPartialAggSpec(
      fn: AggregateFunction,
      keepOuterFilter: Boolean): (AggregateFunction, Seq[Attribute], PushedBuffer) = fn match {
    case c: Count =>
      val partialFn = CurrentOrigin.withOrigin(c.origin)(Count(c.children))
      partialFn.copyTagsFrom(c)
      val outAttr = AttributeReference("partial_count", LongType, nullable = false)()
      (partialFn, Seq(outAttr), PushedCount(outAttr, keepOuterFilter))

    case s: Sum if s.child.dataType.isInstanceOf[IntegralType] =>
      val isAnsi = s.evalContext.evalMode == EvalMode.ANSI
      val partialEvalCtx = if (isAnsi) NumericEvalContext(EvalMode.TRY) else s.evalContext
      val partialFn = CurrentOrigin.withOrigin(s.origin)(Sum(s.child, partialEvalCtx))
      partialFn.copyTagsFrom(s)
      val sumAttr = AttributeReference("partial_sum", LongType, nullable = true)()
      val isEmptyOpt = Option.when(isAnsi)(
        AttributeReference("partial_is_empty", BooleanType, nullable = false)())
      (partialFn, sumAttr +: isEmptyOpt.toSeq,
        PushedIntegralSum(sumAttr, isEmptyOpt, keepOuterFilter))

    case s: Sum if s.child.dataType.isInstanceOf[DecimalType] =>
      val partialFn = CurrentOrigin.withOrigin(s.origin)(Sum(s.child, s.evalContext))
      partialFn.copyTagsFrom(s)
      val sumAttr = AttributeReference("partial_sum", s.dataType, nullable = true)()
      val isEmptyAttr = AttributeReference("partial_is_empty", BooleanType, nullable = false)()
      (partialFn, Seq(sumAttr, isEmptyAttr),
        PushedDecimalSum(sumAttr, isEmptyAttr, keepOuterFilter))
  }

  private def rewriteAggregateExpr(
      rawAe: AggregateExpression,
      expandedAe: AggregateExpression,
      sameSideOpt: Option[SameSidePush],
      multOpt: Option[Attribute]): Expression = {
    sameSideOpt.flatMap(_.buffers.get(rawAe.canonicalized)) match {
      case None =>
        applyMultiplicity(rawAe, multOpt.get)

      case Some(buffer) =>
        val origFn = expandedAe.aggregateFunction
        val outFilter = if (buffer.keepOuterFilter) rawAe.filter else None
        val newFn: AggregateFunction = CurrentOrigin.withOrigin(origFn.origin) {
          buffer match {
            case PushedCount(cntAttr, _) =>
              weightedIntegralSum(cntAttr, multOpt, NumericEvalContext.fromSQLConf(conf))
            case PushedIntegralSum(sumAttr, isEmptyOpt, _) =>
              val s = origFn.asInstanceOf[Sum]
              val value = isEmptyOpt.fold[Expression](sumAttr) { isEmptyAttr =>
                checkedLongSum(sumAttr, isEmptyAttr, s.getContextOrNull())
              }
              weightedIntegralSum(value, multOpt, s.evalContext)
            case PushedDecimalSum(sumAttr, isEmptyAttr, _) =>
              val s = origFn.asInstanceOf[Sum]
              assert(multOpt.isEmpty, "Decimal SUM cannot combine with opposite-side multiplicity")
              MergeDecimalSum(sumAttr, isEmptyAttr, s.evalContext)
          }
        }
        newFn.copyTagsFrom(origFn)
        val result = rawAe.copy(aggregateFunction = newFn, filter = outFilter)
        result.copyTagsFrom(rawAe)
        origFn match {
          case _: Count => Coalesce(Seq(result, Literal(0L)))
          case _ => result
        }
    }
  }

  private def weightedIntegralSum(
      value: Expression,
      multOpt: Option[Attribute],
      evalCtx: NumericEvalContext): AggregateFunction = multOpt match {
    case None => Sum(value, evalCtx)
    case Some(mult) if evalCtx.evalMode == EvalMode.ANSI =>
      SumWithMultiplicity(value, mult, evalCtx)
    case Some(mult) =>
      Sum(Multiply(value, mult, evalCtx), evalCtx)
  }

  private def checkedLongSum(
      sumAttr: Attribute,
      isEmptyAttr: Attribute,
      context: QueryContext): Expression = {
    val contextType = ObjectType(classOf[QueryContext])
    val throwOverflow = StaticInvoke(
      classOf[SumWithMultiplicity],
      LongType,
      "throwLongOverflow",
      Seq(isEmptyAttr, Literal.fromObject(context, contextType)),
      inputTypes = Seq(BooleanType, contextType),
      propagateNull = false,
      returnNullable = false)
    If(
      isEmptyAttr,
      Literal.create(null, LongType),
      If(IsNull(sumAttr), throwOverflow, KnownNotNull(sumAttr)))
  }

  private def applyMultiplicity(ae: AggregateExpression, count: Attribute): Expression = {
    val function = ae.aggregateFunction
    val weighted = CurrentOrigin.withOrigin(function.origin) {
      function match {
        case s: Sum if s.evalContext.evalMode == EvalMode.ANSI =>
          SumWithMultiplicity(s.child, count, s.evalContext)
        case s: Sum =>
          val value = Cast(s.child, LongType, evalMode = EvalMode.LEGACY)
          s.copy(child = Multiply(value, count, s.evalContext))
        case c: Count =>
          val hasNull = c.children.filter(_.nullable).map(IsNull).reduceOption(Or)
          val value = hasNull.fold[Expression](count)(If(_, Literal(0L), count))
          Sum(value, NumericEvalContext.fromSQLConf(conf))
      }
    }
    weighted.copyTagsFrom(function)
    val result = ae.copy(aggregateFunction = weighted)
    result.copyTagsFrom(ae)
    function match {
      case _: Count => Coalesce(Seq(result, Literal(0L)))
      case _ => result
    }
  }

  private def hasPartialAggregateInJoinTree(plan: LogicalPlan): Boolean = plan match {
    case _: PartialAggregate => true
    case j: Join =>
      hasPartialAggregateInJoinTree(j.left) || hasPartialAggregateInJoinTree(j.right)
    case Project(_, child) => hasPartialAggregateInJoinTree(child)
    case _ => false
  }

  private def safeToRepeat(e: Expression): Boolean =
    e.deterministic && !e.containsPattern(PLAN_EXPRESSION)

  private def supportsSameSide(ae: AggregateExpression): Boolean = ae match {
    case AggregateExpression(c: Count, Complete, false, _, _) =>
      c.children.forall(canEvaluateBeforeJoin)
    case AggregateExpression(s: Sum, Complete, false, _, _) =>
      s.evalContext.evalMode != EvalMode.TRY &&
        (s.child.dataType.isInstanceOf[IntegralType] ||
          s.child.dataType.isInstanceOf[DecimalType]) &&
        canEvaluateBeforeJoin(s.child)
    case _ => false
  }

  private def supportsMultiplicity(ae: AggregateExpression): Boolean = ae match {
    case AggregateExpression(_: Count, Complete, false, _, _) => true
    case AggregateExpression(s: Sum, Complete, false, _, _) =>
      s.child.dataType.isInstanceOf[IntegralType] && s.evalContext.evalMode != EvalMode.TRY
    case _ => false
  }

  /**
   * Whether `e` can be safely evaluated before a filtering join without introducing spurious
   * runtime exceptions (e.g., divide-by-zero or arithmetic overflow on rows the join discards).
   */
  private def canEvaluateBeforeJoin(e: Expression): Boolean =
    safeToRepeat(e) && (e match {
      case _: AttributeReference | _: Literal | _: ResolvedCollation => true
      case _ if e.isTotal => e.children.forall(canEvaluateBeforeJoin)
      case UnscaledValue(child) =>
        child.dataType match {
          case DecimalType.Fixed(p, _) if p <= Decimal.MAX_LONG_DIGITS =>
            canEvaluateBeforeJoin(child)
          case _ => false
        }
      case a @ (_: Add | _: Subtract) if a.dataType.isInstanceOf[DecimalType] =>
        (a.children.head.dataType, a.children(1).dataType) match {
          case (DecimalType.Fixed(p1, s1), DecimalType.Fixed(p2, s2)) =>
            val scale = math.max(s1, s2)
            val precision = math.max(p1 - s1, p2 - s2) + scale + 1
            precision <= DecimalType.MAX_PRECISION && a.children.forall(canEvaluateBeforeJoin)
          case _ => false
        }
      case m: Multiply if m.dataType.isInstanceOf[DecimalType] =>
        (m.left.dataType, m.right.dataType) match {
          case (DecimalType.Fixed(p1, _), DecimalType.Fixed(p2, _)) =>
            p1 + p2 + 1 <= DecimalType.MAX_PRECISION &&
              canEvaluateBeforeJoin(m.left) && canEvaluateBeforeJoin(m.right)
          case _ => false
        }
      case d: Divide if d.dataType.isInstanceOf[DecimalType] =>
        (d.left.dataType, d.right) match {
          case (DecimalType.Fixed(p1, s1), r)
              if r.foldable && r.deterministic && r.dataType.isInstanceOf[DecimalType] =>
            val res = d.dataType.asInstanceOf[DecimalType]
            val divisor = r.eval(EmptyRow).asInstanceOf[Decimal]
            divisor != null && divisor.abs.compare(Decimal.ONE) >= 0 &&
              res.scale >= s1 && res.precision - res.scale >= p1 - s1 &&
              canEvaluateBeforeJoin(d.left)
          case _ => false
        }
      case _ => false
    })
}
