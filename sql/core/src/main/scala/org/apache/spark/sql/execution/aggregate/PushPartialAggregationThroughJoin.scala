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

import java.util.IdentityHashMap

import scala.collection.mutable
import scala.jdk.CollectionConverters._

import org.apache.spark.QueryContext
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, JoinSelectionHelper, NormalizeFloatingNumbers}
import org.apache.spark.sql.catalyst.planning.{ExtractAllEquiJoinKeys, ExtractEquiJoinKeys}
import org.apache.spark.sql.catalyst.plans.{FullOuter, Inner, LeftAnti, LeftExistence, LeftOuter, LeftSemi, LeftSingle, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, TreePatternBits}
import org.apache.spark.sql.catalyst.trees.TreePattern._
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, UnsafeRowUtils}
import org.apache.spark.sql.execution.adaptive.LogicalQueryStage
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
    def outputAttrs: Seq[Attribute]
    def keepOuterFilter: Boolean
  }

  private case class PushedCount(
      countAttr: Attribute,
      keepOuterFilter: Boolean) extends PushedBuffer {
    override def outputAttrs: Seq[Attribute] = Seq(countAttr)
  }

  private case class PushedIntegralSum(
      sumAttr: Attribute,
      isEmptyAttr: Option[Attribute],
      keepOuterFilter: Boolean) extends PushedBuffer {
    override def outputAttrs: Seq[Attribute] = sumAttr +: isEmptyAttr.toSeq
  }

  private case class PushedDecimalSum(
      sumAttr: Attribute,
      isEmptyAttr: Attribute,
      keepOuterFilter: Boolean) extends PushedBuffer {
    override def outputAttrs: Seq[Attribute] = Seq(sumAttr, isEmptyAttr)
  }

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

  private def rewrite(
      a: Aggregate,
      topJoin: Join,
      topProject: Option[Project],
      protectedPlans: Set[LogicalPlan]): Option[Aggregate] = {
    if (a.isStreaming || !a.expressions.forall(safeToRepeat) ||
        !topProject.forall(_.projectList.forall(safeToRepeat)) ||
        hasPartialAggregateInJoinTree(topJoin)) {
      return None
    }

    val rawAggs = a.aggregateExpressions.flatMap(_.collect { case ae: AggregateExpression => ae })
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

    val sumInputs = AttributeSet.fromAttributeSets(expandedAggs.values.collect {
      case AggregateExpression(s: Sum, _, _, _, _) => s.references
    })
    val aggValueRefs = AttributeSet.fromAttributeSets(
      expandedAggs.values.map(_.aggregateFunction.references))
    val nonAggRefs = AttributeSet.fromAttributeSets(
      a.groupingExpressions.map(e => replaceAlias(e, aliasMap).references) ++
        a.aggregateExpressions.map { e =>
          val stripped = e.transformDown { case _: AggregateExpression => Literal(1) }
          replaceAlias(stripped, aliasMap).references
        })

    def isProtected(p: LogicalPlan): Boolean =
      protectedPlans.nonEmpty && protectedPlans.contains(withoutDppFilters(p).canonicalized)

    def preservesBroadcast(oldJoin: Join, newJoin: Join): Boolean = {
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

    def sameSideAllowedOn(side: LogicalPlan): Boolean = {
      canPushSameSide && aggValueRefs.subsetOf(side.outputSet) &&
        expandedAggs.values.forall { ae =>
          ae.filter.forall { f =>
            (f.references.subsetOf(side.outputSet) && canEvaluateBeforeJoin(f)) ||
              f.references.intersect(side.outputSet).isEmpty
          }
        }
    }

    def tryBuildSameSide(side: LogicalPlan, needed: AttributeSet): Option[PushOutcome] = {
      if (isProtected(side) || side.isInstanceOf[PartialAggregate] ||
          side.isInstanceOf[Aggregate] || !sameSideAllowedOn(side)) {
        return None
      }
      val keys = side.output.filter(needed.contains).distinctBy(_.exprId)
      if (!canGroupIdenticalRows(keys) || !shouldReduce(Some(side), keys)) {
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

        expandedAe.aggregateFunction match {
          case c: Count =>
            val partialFn = CurrentOrigin.withOrigin(c.origin)(Count(c.children))
            partialFn.copyTagsFrom(c)
            val outAttr = AttributeReference("partial_count", LongType, nullable = false)()
            partialFns += partialFn
            partialFilters += pushedFilter
            bufferAttrs += outAttr
            bufferMap += key -> PushedCount(outAttr, keepOuterFilter)

          case s: Sum if s.child.dataType.isInstanceOf[IntegralType] =>
            val isAnsi = s.evalContext.evalMode == EvalMode.ANSI
            val partialEvalCtx =
              if (isAnsi) NumericEvalContext(EvalMode.TRY) else s.evalContext
            val partialFn = CurrentOrigin.withOrigin(s.origin)(Sum(s.child, partialEvalCtx))
            partialFn.copyTagsFrom(s)
            val sumAttr = AttributeReference("partial_sum", LongType, nullable = true)()
            val isEmptyOpt = Option.when(isAnsi)(
              AttributeReference("partial_is_empty", BooleanType, nullable = false)())
            partialFns += partialFn
            partialFilters += pushedFilter
            bufferAttrs += sumAttr
            isEmptyOpt.foreach(bufferAttrs += _)
            bufferMap += key -> PushedIntegralSum(sumAttr, isEmptyOpt, keepOuterFilter)

          case s: Sum if s.child.dataType.isInstanceOf[DecimalType] =>
            val partialFn = CurrentOrigin.withOrigin(s.origin)(Sum(s.child, s.evalContext))
            partialFn.copyTagsFrom(s)
            val sumAttr = AttributeReference("partial_sum", s.dataType, nullable = true)()
            val isEmptyAttr =
              AttributeReference("partial_is_empty", BooleanType, nullable = false)()
            partialFns += partialFn
            partialFilters += pushedFilter
            bufferAttrs += sumAttr
            bufferAttrs += isEmptyAttr
            bufferMap += key -> PushedDecimalSum(sumAttr, isEmptyAttr, keepOuterFilter)
        }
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

    def tryBuildCount(side: LogicalPlan): Option[PushOutcome] = {
      if (!canPushCount || isProtected(side) || side.isInstanceOf[PartialAggregate] ||
          side.isInstanceOf[Aggregate] || sumInputs.intersect(side.outputSet).nonEmpty) {
        return None
      }
      val keys = side.output.distinctBy(_.exprId)
      if (!canGroupIdenticalRows(keys) || !shouldReduce(Some(side), keys)) {
        return None
      }
      val partialCount = Count(Literal(1))
      val countAttr = AttributeReference("multiplicity", LongType, nullable = false)()
      val partialNode = PartialAggregate(
        groupingExpressions = keys,
        aggregateFunctions = Seq(partialCount),
        filters = Seq(None),
        resultExpressions = keys :+ countAttr,
        child = side)
      Some(PushOutcome(plan = partialNode, multiplicity = Some(countAttr)))
    }

    def rebuildWrapped(
        plan: LogicalPlan,
        wrapperProj: Option[Seq[Attribute]],
        addedAttrs: Seq[Attribute]): LogicalPlan = wrapperProj match {
      case Some(origAttrs) =>
        val kept = (origAttrs.filter(plan.outputSet.contains) ++ addedAttrs).distinctBy(_.exprId)
        if (kept == plan.output) plan else Project(kept, plan)
      case None => plan
    }

    def pushJoinTree(
        plan: LogicalPlan,
        parentNeeded: AttributeSet,
        allowStop: Boolean,
        allowSameSide: Boolean,
        allowCount: Boolean): Option[PushOutcome] = {
      if (isProtected(plan)) {
        return None
      }

      val (wrapperProj, unwrapped) = plan match {
        case Project(projList, j: Join) if projList.forall(_.isInstanceOf[Attribute]) =>
          (Some(projList.map(_.asInstanceOf[Attribute])), j)
        case j: Join => (None, j)
        case other =>
          val res = if (allowStop && allowSameSide) {
            tryBuildSameSide(other, parentNeeded)
          } else {
            None
          }
          return res
      }

      val join = unwrapped
      val validJoin = join match {
        case ExtractEquiJoinKeys(Inner | LeftSemi | LeftAnti, _, _, _, _, _, _, _)
            if !join.isStreaming && join.condition.forall(safeToRepeat) &&
              !join.children.exists(_.isInstanceOf[PartialAggregate]) =>
          true
        case _ => false
      }
      if (!validJoin) {
        return if (allowStop && allowSameSide) {
          tryBuildSameSide(plan, parentNeeded)
        } else {
          None
        }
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

      val leftEligibleSame = allowSameSide && canDescendLeft && sameSideAllowedOn(join.left)
      val rightEligibleSame = allowSameSide && canDescendRight && sameSideAllowedOn(join.right)
      val canDescendLeftCount = !isBoundary && canDescendLeft && allowCount
      val canDescendRightCount = !isBoundary && canDescendRight && allowCount

      var leftOutcome: Option[PushOutcome] = None
      var rightOutcome: Option[PushOutcome] = None

      // Prefer opposite-side PartialCount at the outermost inner shuffle/expanding boundary before
      // descending into the same-side branch, so an inner join side cannot preempt the single
      // multiplicity slot from an outer fanout-reducing dimension (e.g., Q24a/b without CBO).
      if (join.joinType == Inner && isBoundary && allowCount) {
        if (leftEligibleSame && !rightEligibleSame && (!rightIsBuild || isExpanding)) {
          rightOutcome = tryBuildCount(join.right)
        } else if (rightEligibleSame && !leftEligibleSame && (!leftIsBuild || isExpanding)) {
          leftOutcome = tryBuildCount(join.left)
        }
      }

      val childAllowCount = allowCount &&
        leftOutcome.forall(_.multiplicity.isEmpty) &&
        rightOutcome.forall(_.multiplicity.isEmpty)

      if (leftOutcome.isEmpty && (leftEligibleSame || canDescendLeftCount)) {
        leftOutcome = pushJoinTree(
          join.left, leftNeeded, allowStop = isBoundary,
          allowSameSide = leftEligibleSame, allowCount = childAllowCount)
      }
      if (rightOutcome.isEmpty &&
          ((rightEligibleSame && leftOutcome.forall(_.sameSide.isEmpty)) ||
            (canDescendRightCount && leftOutcome.forall(_.multiplicity.isEmpty)))) {
        rightOutcome = pushJoinTree(
          join.right, rightNeeded, allowStop = isBoundary,
          allowSameSide = rightEligibleSame && leftOutcome.forall(_.sameSide.isEmpty),
          allowCount = childAllowCount && leftOutcome.forall(_.multiplicity.isEmpty))
      }

      // Opposite-side PartialCount on a non-build side of an inner shuffle/expanding join when
      // neither side already claimed multiplicity above or during descent.
      val hasMultiplicity = leftOutcome.exists(_.multiplicity.isDefined) ||
        rightOutcome.exists(_.multiplicity.isDefined)
      if (join.joinType == Inner && isBoundary && allowCount && !hasMultiplicity) {
        val canCountLeft = leftOutcome.isEmpty && (!leftIsBuild || isExpanding)
        val canCountRight = rightOutcome.isEmpty && (!rightIsBuild || isExpanding)
        val preferLeft = canCountLeft &&
          (!canCountRight || join.left.stats.sizeInBytes <= join.right.stats.sizeInBytes)
        if (preferLeft) {
          leftOutcome = tryBuildCount(join.left)
          if (leftOutcome.isEmpty && canCountRight) {
            rightOutcome = tryBuildCount(join.right)
          }
        } else if (canCountRight) {
          rightOutcome = tryBuildCount(join.right)
          if (rightOutcome.isEmpty && canCountLeft) {
            leftOutcome = tryBuildCount(join.left)
          }
        }
      }

      val combined = if (leftOutcome.isDefined || rightOutcome.isDefined) {
        def attempt(
            lOpt: Option[PushOutcome],
            rOpt: Option[PushOutcome]): Option[PushOutcome] = {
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
          Some(PushOutcome(rebuildWrapped(newJoin, wrapperProj, added), sameSide, mult))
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
      } else {
        None
      }

      combined.orElse {
        if (allowStop && allowSameSide) tryBuildSameSide(plan, parentNeeded) else None
      }
    }

    pushJoinTree(
      topJoin,
      parentNeeded = nonAggRefs,
      allowStop = false,
      allowSameSide = canPushSameSide,
      allowCount = canPushCount).map { outcome =>
      val input = topProject.fold[LogicalPlan](outcome.plan) { p =>
        val kept = p.projectList.filter(_.references.subsetOf(outcome.plan.outputSet))
        val newProjList = (kept ++ outcome.addedAttrs).distinctBy(_.exprId)
        p.copy(projectList = newProjList, child = outcome.plan)
      }
      val results = a.aggregateExpressions.map { e =>
        e.transformUp {
          case rawAe: AggregateExpression =>
            rewriteAggregateExpr(rawAe, expandedAggs(rawAe.canonicalized),
              outcome.sameSide, outcome.multiplicity)
        }.asInstanceOf[NamedExpression]
      }
      a.copy(aggregateExpressions = results, child = input)
    }
  }

  private def rewriteAggregateExpr(
      rawAe: AggregateExpression,
      expandedAe: AggregateExpression,
      sameSideOpt: Option[SameSidePush],
      multOpt: Option[Attribute]): Expression = {
    sameSideOpt.flatMap(_.buffers.get(rawAe.canonicalized)) match {
      case None =>
        // Opposite-side PartialCount only.
        applyMultiplicity(rawAe, multOpt.get)

      case Some(buffer) =>
        val origFn = expandedAe.aggregateFunction
        val outFilter = if (buffer.keepOuterFilter) rawAe.filter else None
        val newFn: AggregateFunction = CurrentOrigin.withOrigin(origFn.origin) {
          buffer match {
            case PushedCount(cntAttr, _) =>
              val evalCtx = NumericEvalContext.fromSQLConf(conf)
              multOpt match {
                case None => Sum(cntAttr, evalCtx)
                case Some(mult) if evalCtx.evalMode == EvalMode.ANSI =>
                  SumWithMultiplicity(cntAttr, mult, evalCtx)
                case Some(mult) =>
                  Sum(Multiply(cntAttr, mult, evalCtx), evalCtx)
              }
            case PushedIntegralSum(sumAttr, isEmptyOpt, _) =>
              val s = origFn.asInstanceOf[Sum]
              val value = isEmptyOpt.fold[Expression](sumAttr) { isEmptyAttr =>
                checkedLongSum(sumAttr, isEmptyAttr, s.getContextOrNull())
              }
              multOpt match {
                case None => Sum(value, s.evalContext)
                case Some(mult) if s.evalContext.evalMode == EvalMode.ANSI =>
                  SumWithMultiplicity(value, mult, s.evalContext)
                case Some(mult) =>
                  Sum(Multiply(value, mult, s.evalContext), s.evalContext)
              }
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

  private[aggregate] def canGroupIdenticalRows(keys: Seq[Attribute]): Boolean =
    keys.nonEmpty && keys.forall { key =>
      val dt = key.dataType
      RowOrdering.isOrderable(dt) && UnsafeRowUtils.isBinaryStable(dt) &&
        !NormalizeFloatingNumbers.needNormalize(dt) &&
        !dt.existsRecursively(_.isInstanceOf[UserDefinedType[_]])
    }

  private def isExpandingJoin(join: Join): Boolean =
    !isCartesianFallback(join) &&
      join.stats.rowCount.exists { joinCnt =>
        join.children.flatMap(_.stats.rowCount).maxOption.exists(maxCnt => joinCnt > maxCnt * 2)
      }

  private def isCartesianFallback(join: Join): Boolean = join match {
    case ExtractAllEquiJoinKeys(
        Inner | LeftOuter | RightOuter | FullOuter,
        leftKeys, rightKeys, _, _, left, right, _) =>
      val leftRows = left.stats.rowCount
      val rightRows = right.stats.rowCount
      val joinRows = join.stats.rowCount
      val hasKeyStats = leftKeys.zip(rightKeys).exists { case (lk, rk) =>
        (CharVarcharUtils.stripCastToPlainString(lk),
          CharVarcharUtils.stripCastToPlainString(rk)) match {
          case (la: Attribute, ra: Attribute) =>
            left.stats.attributeStats.get(la).exists(_.hasCountStats) &&
              right.stats.attributeStats.get(ra).exists(_.hasCountStats)
          case _ => false
        }
      }
      val leftUnique = left.distinctKeys.exists(_.subsetOf(DistinctKeyVisitor.joinKeySet(leftKeys)))
      val rightUnique =
        right.distinctKeys.exists(_.subsetOf(DistinctKeyVisitor.joinKeySet(rightKeys)))
      !hasKeyStats && !leftUnique && !rightUnique && (for {
        lr <- leftRows if lr > 1
        rr <- rightRows if rr > 1
        jr <- joinRows
      } yield jr == lr * rr).getOrElse(false)
    case _ => false
  }

  private def unwrapLogicalQueryStages(plan: LogicalPlan): LogicalPlan = {
    if (!plan.containsPattern(LOGICAL_QUERY_STAGE)) {
      plan
    } else {
      plan.transformDownWithPruning(_.containsPattern(LOGICAL_QUERY_STAGE)) {
        case lqs: LogicalQueryStage => lqs.logicalPlan
      }
    }
  }

  private[aggregate] def estimateGroupReductionRatio(
      groupingExprs: Seq[Expression],
      rawPlan: LogicalPlan): Option[Double] = {
    if (rawPlan.stats.rowCount.exists(_ <= 1L)) {
      return Some(1.0)
    }

    // A materialized LogicalQueryStage drops column attributeStats, causing any Join above it
    // to lose join selectivity and fall back to Cartesian product during AQE replanning.
    // Unwrap LogicalQueryStage inside joins to recover the pre-AQE logical statistics.
    val hasJoinOverLqs = rawPlan.containsPattern(LOGICAL_QUERY_STAGE) && rawPlan.exists {
      case j: Join => j.containsPattern(LOGICAL_QUERY_STAGE)
      case _ => false
    }
    val plan = if (hasJoinOverLqs) unwrapLogicalQueryStages(rawPlan) else rawPlan

    def constrainsAttr(cond: Expression, attr: Attribute): Boolean = cond match {
      case And(l, r) => constrainsAttr(l, attr) || constrainsAttr(r, attr)
      case _: IsNotNull | _: BloomFilterMightContain | _: DynamicPruning => false
      case other => other.references.contains(attr)
    }

    def findLeaf(p: LogicalPlan): Option[LeafNode] = p match {
      case lqs: LogicalQueryStage => findLeaf(lqs.logicalPlan)
      case leaf: LeafNode => Some(leaf)
      case Filter(_, child) => findLeaf(child)
      case Project(_, child) => findLeaf(child)
      case _ => None
    }

    def hasCartesianFallbackRowCount(p: LogicalPlan): Boolean = p match {
      case Join(left, _, LeftExistence(_) | LeftSingle, _, _) => hasCartesianFallbackRowCount(left)
      case j: Join =>
        isCartesianFallback(j) ||
          hasCartesianFallbackRowCount(j.left) ||
          hasCartesianFallbackRowCount(j.right)
      case u: Union => u.children.exists(hasCartesianFallbackRowCount)
      case i: Intersect =>
        val chosen = if (i.left.stats.sizeInBytes < i.right.stats.sizeInBytes) i.left else i.right
        hasCartesianFallbackRowCount(chosen)
      case _: Aggregate | _: Distinct | _: GlobalLimit | _: LocalLimit | _: Tail | _: Sample =>
        false
      case u: UnaryNode => hasCartesianFallbackRowCount(u.child)
      case _ => false
    }

    if (hasCartesianFallbackRowCount(plan)) {
      return None
    }

    plan.stats.rowCount match {
      case None => None
      case Some(rows) if rows <= 1 => Some(1.0)
      case Some(rows) =>
        val rowCount = rows.toDouble
        // Maps each leaf origin to (attrExprId -> (expectedNdv, alreadyCounted)).
        // An attribute counted on one side of an inner equi-join `lk = rk` is also recorded as
        // `alreadyCounted` on the opposite side's origin so conditional intra-table correlation
        // backoff does not depend on which side's equivalent key attribute was projected.
        val perOriginNdvs =
          new IdentityHashMap[LogicalPlan, mutable.HashMap[ExprId, (Double, Boolean)]]()
        val perOriginMaxRows = new IdentityHashMap[LogicalPlan, Double]()

        def recordNdv(
            origin: LogicalPlan,
            exprId: ExprId,
            ndv: Double,
            nextMaxRows: Double,
            alreadyCounted: Boolean): Unit = {
          val ndvs = perOriginNdvs.computeIfAbsent(origin, _ => mutable.HashMap.empty)
          ndvs(exprId) = ndvs.get(exprId) match {
            case Some((prevD, prevCounted)) => (prevD.min(ndv), prevCounted && alreadyCounted)
            case None => (ndv, alreadyCounted)
          }
          val prevMax = Option(perOriginMaxRows.get(origin)).getOrElse(rowCount)
          perOriginMaxRows.put(origin, prevMax.min(nextMaxRows))
        }

        def tryRecordExpr(
            expr: Expression,
            p: LogicalPlan,
            branchMaxRows: Double,
            alreadyCounted: Boolean = false): Boolean =
          expr match {
            case e if e.deterministic && e.references.isEmpty => true
            case e if e.deterministic && e.references.size == 1 =>
              tryRecordAttr(e.references.head, p, branchMaxRows, alreadyCounted)
            case _ => false
          }

        def tryRecordAttr(
            attr: Attribute,
            p: LogicalPlan,
            branchMaxRows: Double,
            alreadyCounted: Boolean = false): Boolean = {
          val nextMaxRows = p.stats.rowCount.filter(_ > 0)
            .fold(branchMaxRows)(r => branchMaxRows.min(r.toDouble))
          p match {
            case lqs: LogicalQueryStage =>
              tryRecordAttr(attr, lqs.logicalPlan, nextMaxRows, alreadyCounted)
            case Project(projectList, child) =>
              projectList.find(_.exprId == attr.exprId) match {
                case Some(Alias(e, _)) => tryRecordExpr(e, child, nextMaxRows, alreadyCounted)
                case _ => tryRecordAttr(attr, child, nextMaxRows, alreadyCounted)
              }
            case Filter(cond, child) if !constrainsAttr(cond, attr) =>
              tryRecordAttr(attr, child, nextMaxRows, alreadyCounted)
            case j @ Join(left, right, jt, _, _) if left.outputSet.contains(attr) =>
              if (!alreadyCounted && jt == Inner) {
                j match {
                  case ExtractAllEquiJoinKeys(_, lKeys, rKeys, _, _, _, _, _) =>
                    lKeys.zip(rKeys).foreach {
                      case (la: Attribute, ra: Attribute) if la.exprId == attr.exprId =>
                        tryRecordAttr(ra, right, nextMaxRows, alreadyCounted = true)
                      case _ =>
                    }
                  case _ =>
                }
              }
              tryRecordAttr(attr, left, nextMaxRows, alreadyCounted)
            case j @ Join(left, right, jt, _, _) if right.outputSet.contains(attr) =>
              if (!alreadyCounted && jt == Inner) {
                j match {
                  case ExtractAllEquiJoinKeys(_, lKeys, rKeys, _, _, _, _, _) =>
                    lKeys.zip(rKeys).foreach {
                      case (la: Attribute, ra: Attribute) if ra.exprId == attr.exprId =>
                        tryRecordAttr(la, left, nextMaxRows, alreadyCounted = true)
                      case _ =>
                    }
                  case _ =>
                }
              }
              tryRecordAttr(attr, right, nextMaxRows, alreadyCounted)
            case pa: PartialAggregate =>
              tryRecordAttr(attr, pa.child, nextMaxRows, alreadyCounted)
            case _ =>
              val ndvOpt = for {
                originRows <- p.stats.rowCount if originRows > 0
                stat <- p.stats.attributeStats.get(attr)
                distinctCount <- stat.distinctCount
              } yield {
                val adjusted =
                  if (stat.nullCount.exists(_ > 0)) distinctCount + 1 else distinctCount
                val n0 = originRows.toDouble
                val d0 = adjusted.toDouble.min(n0)
                val expected = if (nextMaxRows < n0 && d0 > 1.0 && d0 < n0) {
                  -d0 * math.expm1((n0 / d0) * math.log1p(-nextMaxRows / n0))
                } else {
                  d0.min(nextMaxRows)
                }
                (findLeaf(p).getOrElse(p), expected)
              }
              ndvOpt.exists { case (origin, d) =>
                recordNdv(origin, attr.exprId, d, nextMaxRows, alreadyCounted)
                true
              }
          }
        }

        if (!groupingExprs.forall(tryRecordExpr(_, plan, rowCount))) {
          None
        } else {
          val estimatedGroups = perOriginNdvs.entrySet().asScala.foldLeft(1.0) { (acc, entry) =>
            var weight = 1.0
            var combined = 1.0
            entry.getValue.values.toSeq.sortBy(-_._1).foreach { case (d, alreadyCounted) =>
              if (!alreadyCounted) {
                combined *= math.pow(d.max(1.0), weight)
              }
              weight *= 0.5
            }
            val originMaxRows = Option(perOriginMaxRows.get(entry.getKey)).getOrElse(rowCount)
            acc * combined.min(originMaxRows)
          }
          Some((estimatedGroups / rowCount).min(1.0))
        }
    }
  }

  private[aggregate] def shouldReduce(
      input: Option[LogicalPlan],
      keys: Seq[Attribute]): Boolean = {
    val ratio = conf.pushPartialAggregationThroughJoinMaxReductionRatio
    val matchingInput = input.filter(p => AttributeSet(keys).subsetOf(p.outputSet))
    val keySet = DistinctKeyVisitor.joinKeySet(keys)
    val alreadyUnique = matchingInput.exists { p =>
      val unwrapped = unwrapLogicalQueryStages(p)
      p.maxRows.exists(_ <= 1L) || unwrapped.maxRows.exists(_ <= 1L) ||
        unwrapped.distinctKeys.exists(_.subsetOf(keySet)) ||
        p.stats.rowCount.exists { rows =>
          rows <= 1L || keys.exists { key =>
            p.stats.attributeStats.get(key).flatMap(_.distinctCount).exists(_ >= rows)
          }
        }
    }
    if (alreadyUnique) {
      return false
    }
    val estimatedRatio = matchingInput.flatMap(p => estimateGroupReductionRatio(keys, p))
    if (ratio == 1.0) {
      val uniqueBand = 1.0 - conf.ndvMaxError
      estimatedRatio.forall(_ < uniqueBand)
    } else {
      estimatedRatio.exists(_ <= ratio)
    }
  }
}
