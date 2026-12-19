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

package org.apache.spark.sql.catalyst.optimizer

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern._
import org.apache.spark.sql.catalyst.trees.TreePatternBits
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, UserDefinedType}

/**
 * Single-pass N-way map-side [[PartialAggregate]] pushdown through join trees:
 *  - **Multiset context**: beneath an [[Aggregate]] whose aggregate functions all implement
 *    [[SplittableAggregate]], descends directly over Spark's `LogicalPlan` equi-join tree
 *    (`Inner` both sides; `LeftOuter`/`LeftSemi`/`LeftAnti` left preserved side; `RightOuter`
 *    right preserved side) to push map-side [[PartialAggregate]] operators as close to reducible
 *    leaf scans as possible, falling back to intermediate subtrees when a join drops a high-NDV
 *    key. Relies on the **Locality Theorem of Multiplicity**: a pushed node `P` with column
 *    aggregates `A_col(P)` emits `partial_count(1)` iff `totalMultAggs -- A_col(P)` is non-empty,
 *    independent of sibling push decisions or local broadcast rollbacks. Post-join merging and
 *    multiplicity scaling are encapsulated inside [[MergeBuffer]].
 *  - **Set (duplicate-agnostic) context**: recursively pushes group-only [[PartialAggregate]]
 *    deduplicators through `Inner`, outer, or `Cross` join subtrees beneath non-broadcast
 *    `LeftSemi`/`LeftAnti` right children and beneath `DISTINCT`-only / all-`DISTINCT` aggregates.
 */
object PushPartialAggregationThroughJoin extends Rule[LogicalPlan]
  with AliasHelper
  with PredicateHelper
  with JoinSelectionHelper {

  def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.partialAggregationOptimizationEnabled ||
        !conf.useHashAggregation ||
        plan.isInstanceOf[Subquery] ||
        !(plan.containsPattern(LEFT_SEMI_OR_ANTI_JOIN) ||
          plan.containsAllPatterns(AGGREGATE, JOIN))) {
      // Defer during `OptimizeSubqueries`'s early per-subquery pass (rooted at `Subquery`) so
      // `MergeSubplans` sees unrewritten sibling subqueries; the main-plan pass traverses them.
      return plan
    }

    val dppProtected = dppProtectedPlans(plan)
    val patternCond: TreePatternBits => Boolean = p =>
      p.containsPattern(LEFT_SEMI_OR_ANTI_JOIN) || p.containsAllPatterns(AGGREGATE, JOIN)

    transformUpSkippingDppBuildPlans(plan, patternCond) {
      case j @ Join(_, right, LeftSemiOrAnti(_), condition, _)
          if !j.isStreaming &&
            condition.forall(_.deterministic) &&
            !canPlanAsBroadcastHashJoin(j, conf) &&
            !isDppProtected(right, dppProtected) =>
        deduplicateSetTree(right, dppProtected).map(r => j.copy(right = r)).getOrElse(j)

      case agg @ Aggregate(groupingExps, aggExps, JoinWithOptionalProject(projectListOpt, j), _)
          if isEligibleRoot(agg, groupingExps, aggExps, projectListOpt, j) =>
        tryPushAggThroughJoinTree(agg, j, projectListOpt, dppProtected)
          .orElse(tryDeduplicateDistinctJoin(agg, aggExps, projectListOpt, j, dppProtected))
          .getOrElse(agg)
    }
  }

  private def isEligibleRoot(
      agg: Aggregate,
      groupingExps: Seq[Expression],
      aggExps: Seq[NamedExpression],
      projectListOpt: Option[Seq[NamedExpression]],
      j: Join): Boolean = {
    !agg.isStreaming &&
      !hasDirectPartialAggregate(j) &&
      isSupportedJoin(j) &&
      j.condition.forall(_.deterministic) &&
      groupingExps.forall(_.deterministic) &&
      aggExps.forall(_.deterministic) &&
      projectListOpt.forall(_.forall(_.deterministic))
  }

  // ===============================================================================================
  // Multiset-context N-way eager aggregation pushdown
  // ===============================================================================================

  private object SplittableEquiJoin {
    def unapply(join: Join): Option[(JoinType, Seq[Expression], Seq[Expression])] = join match {
      case ExtractEquiJoinKeys(
          jt @ (Inner | LeftOuter | RightOuter | LeftSemi | LeftAnti),
          leftKeys, rightKeys, None, _, _, _, _)
          if !join.isStreaming &&
            join.condition.forall(_.deterministic) &&
            !join.condition.exists(_.containsPattern(PLAN_EXPRESSION)) &&
            ExtractEquiJoinKeys.nullSafeKeysWithNullDefault(leftKeys).isEmpty =>
        Some((jt, leftKeys, rightKeys))
      case _ => None
    }
  }

  private case class PushResult(
      plan: LogicalPlan,
      keyRewrites: Map[Expression, Expression] = Map.empty,
      // Keyed by `colAgg.canonicalized` (each column aggregate maps to at most one pushed node).
      pushedBuffers: Map[Expression, (Int, Seq[Attribute])] = Map.empty,
      mults: Seq[(Int, Attribute)] = Nil,
      pushed: Boolean = false,
      extraOutputs: Seq[Attribute] = Nil)

  private def tryPushAggThroughJoinTree(
      agg: Aggregate,
      topJoin: Join,
      topProjOpt: Option[Seq[NamedExpression]],
      dppProtected: Set[LogicalPlan]): Option[LogicalPlan] = {
    if (!agg.groupingExpressions.forall(_.isInstanceOf[Attribute])) {
      return None
    }
    val rawAggs =
      agg.aggregateExpressions.flatMap(_.collect { case ae: AggregateExpression => ae })
    if (rawAggs.exists(SplittableAggregate.unapply(_).isEmpty) ||
        (rawAggs.isEmpty && topJoin.joinType != Inner)) {
      // Leave distinct-only aggregates on outer/cross joins to Set-context deduplication so both
      // sides remain eligible for deduplication.
      return None
    }

    val colAggs = rawAggs.filter(_.references.nonEmpty)
    val totalMultAggKeys = rawAggs.collect {
      case ae if ae.aggregateFunction.asInstanceOf[SplittableAggregate].needsMultiplicity =>
        ae.canonicalized
    }.toSet

    val topProjList = topProjOpt.getOrElse(topJoin.output).distinctBy(_.exprId)
    val refTopProjList = topProjList.filter(_.references.nonEmpty)
    val groupAttrs = agg.groupingExpressions.map(_.asInstanceOf[Attribute])

    var nextNodeId = 0
    def freshId(): Int = { val id = nextNodeId; nextNodeId += 1; id }

    def pushDown(
        name: String,
        plan: LogicalPlan,
        joinKeys: Seq[Expression],
        projectList: Seq[NamedExpression],
        groupingExps: Seq[Attribute],
        colAggs: Seq[AggregateExpression],
        allowPush: Boolean,
        isRoot: Boolean): PushResult = {
      val unpushed = PushResult(plan)
      if (!allowPush || (!isRoot && isDppProtected(plan, dppProtected))) {
        return unpushed
      }

      val descended = plan match {
        case JoinWithOptionalProject(innerProjOpt, j)
            if (isRoot && innerProjOpt.isEmpty) ||
              (!isRoot && innerProjOpt.forall(_.forall(_.isInstanceOf[Attribute]))) =>
          SplittableEquiJoin.unapply(j).flatMap { case (jt, lKeys, rKeys) =>
            val condRefs = j.condition.map(_.references.toSeq).getOrElse(Nil)
            val allProj = (condRefs ++ projectList).distinctBy(_.exprId)
            val (lProj, rProj, remProj) =
              partitionBySide(allProj, j.left.outputSet, j.right.outputSet)(_.references)
            val (lParentKeys, rParentKeys, remKeys) =
              partitionBySide(joinKeys, j.left.outputSet, j.right.outputSet)(_.references)
            val lOut = AttributeSet(lProj.map(_.toAttribute))
            val rOut = AttributeSet(rProj.map(_.toAttribute))
            val (lAggs, rAggs, remAggs) = partitionBySide(colAggs, lOut, rOut)(_.references)
            if (remProj.nonEmpty || remKeys.nonEmpty || remAggs.nonEmpty) {
              None
            } else {
              val (sideLeft, sideRight) = jt match {
                case Inner => (true, true)
                case LeftOuter | LeftSemi | LeftAnti => (true, false)
                case RightOuter => (false, true)
                case _ => (false, false)
              }
              val (bhjLeft, bhjRight) = if (isRoot || isSupportedJoin(j)) {
                (true, true)
              } else {
                getBroadcastHashJoinBuildSide(j, conf) match {
                  case Some(BuildLeft) => (false, true)
                  case Some(BuildRight) => (true, false)
                  case None => (true, true)
                }
              }
              val (lGroup, rGroup, _) = partitionBySide(groupingExps, lOut, rOut)(_.references)
              val resL = pushDown(
                if (isRoot) "left" else s"${name}_l", j.left, lParentKeys ++ lKeys,
                lProj, lGroup, lAggs, sideLeft && bhjLeft, isRoot = false)
              val resR = pushDown(
                if (isRoot) "right" else s"${name}_r", j.right, rParentKeys ++ rKeys,
                rProj, rGroup, rAggs, sideRight && bhjRight, isRoot = false)

              val wrapperAttrs = innerProjOpt.map(_.map(_.asInstanceOf[Attribute]))
              combineWithBroadcastRollback(
                j, resL, resR, PushResult(j.left), PushResult(j.right),
                resL.pushed && resR.pushed) { (rL, rR) =>
                if (!rL.pushed && !rR.pushed) {
                  None
                } else {
                  val newLKeys = lKeys.map(k => rL.keyRewrites.getOrElse(k.canonicalized, k))
                  val newRKeys = rKeys.map(k => rR.keyRewrites.getOrElse(k.canonicalized, k))
                  val newCond = if (newLKeys == lKeys && newRKeys == rKeys) {
                    j.condition
                  } else {
                    newLKeys.zip(newRKeys)
                      .map { case (l, r) => EqualTo(l, r): Expression }
                      .reduceLeftOption(And)
                  }
                  val newJoin = j.copy(left = rL.plan, right = rR.plan, condition = newCond)
                  if (!preservesBroadcastPlan(j, newJoin, dppProtected)) {
                    None
                  } else {
                    val extra = (rL.extraOutputs ++ rR.extraOutputs).distinctBy(_.exprId)
                    val outPlan = wrapperAttrs match {
                      case Some(origAttrs) =>
                        val kept = (origAttrs.filter(newJoin.outputSet.contains) ++ extra)
                          .distinctBy(_.exprId)
                        if (kept == newJoin.output) newJoin else Project(kept, newJoin)
                      case None => newJoin
                    }
                    Some(PushResult(
                      plan = outPlan,
                      keyRewrites = rL.keyRewrites ++ rR.keyRewrites,
                      pushedBuffers = rL.pushedBuffers ++ rR.pushedBuffers,
                      mults = rL.mults ++ rR.mults,
                      pushed = true,
                      extraOutputs = extra))
                  }
                }
              }
            }
          }
        case _ => None
      }

      descended.getOrElse {
        if (isRoot) {
          unpushed
        } else {
          tryPushNode(
            freshId, name, plan, joinKeys, projectList, groupingExps, colAggs,
            totalMultAggKeys, dppProtected).getOrElse(unpushed)
        }
      }
    }

    val res = pushDown(
      "root", topJoin, Nil, refTopProjList, groupAttrs, colAggs, allowPush = true, isRoot = true)
    if (!res.pushed) {
      return None
    }
    val missingTopAliases = topProjList.collect {
      case a: Alias if !res.plan.outputSet.contains(a.toAttribute) => a
    }
    Some(rewriteFinalAggregate(agg, rawAggs, res, missingTopAliases))
  }

  private def tryPushNode(
      freshId: () => Int,
      name: String,
      plan: LogicalPlan,
      joinKeys: Seq[Expression],
      projectList: Seq[NamedExpression],
      groupingExps: Seq[Attribute],
      colAggs: Seq[AggregateExpression],
      totalMultAggKeys: Set[Expression],
      dppProtected: Set[LogicalPlan]): Option[PushResult] = {
    if (isDppProtected(plan, dppProtected) ||
        !joinKeys.forall(canPushUnconditionally) ||
        !projectList.forall(e => canPushUnconditionally(trimAliases(e))) ||
        !colAggs.forall(_.aggregateFunction.children.forall(canPushUnconditionally))) {
      return None
    }
    val bufAttrs = colAggs.flatMap(
      _.aggregateFunction.asInstanceOf[SplittableAggregate]
        .partialAggregateFunction.aggBufferAttributes)
    if (!Aggregate.supportsHashAggregate(bufAttrs, joinKeys ++ groupingExps)) {
      return None
    }
    val groupSet = AttributeSet(groupingExps)
    val underlyingGroupExps = projectList.filter(ne => groupSet.contains(ne.toAttribute))
    val unwrappedGroupExps = underlyingGroupExps.map {
      case Alias(child, _) => child
      case other => other
    }
    if (isAlreadyReduced(plan, ExpressionSet(joinKeys ++ unwrappedGroupExps))) {
      return None
    }
    val ratio = EstimationUtils.estimateGroupReductionRatio(
      AttributeSet(joinKeys ++ underlyingGroupExps).toSeq, plan)
    if (!meetsBenefitRatio(ratio)) {
      return None
    }

    val nodeId = freshId()
    val ownedKeys = colAggs.map(_.canonicalized).toSet
    val needMult = totalMultAggKeys.exists(!ownedKeys.contains(_))
    val (keyRewrites, complexJoinKeys) = pullOutJoinKeys(name, joinKeys, projectList, groupingExps)

    val partialAggs = new ArrayBuffer[AggregateExpression]()
    val allBuffers = new ArrayBuffer[Attribute]()
    val buffersByKey = mutable.LinkedHashMap.empty[Expression, (Int, Seq[Attribute])]
    colAggs.foreach { ae =>
      buffersByKey.getOrElseUpdate(ae.canonicalized, {
        val targetFn = ae.aggregateFunction.asInstanceOf[SplittableAggregate]
          .partialAggregateFunction
        val bufs = targetFn.aggBufferAttributes.map(_.newInstance())
        partialAggs += ae.copy(aggregateFunction = targetFn, mode = Partial)
        allBuffers ++= bufs
        (nodeId, bufs)
      })
    }
    val multAttr = Option.when(needMult) {
      val countOne = Count(Literal(1))
      val buf = countOne.aggBufferAttributes.head.newInstance()
      partialAggs += AggregateExpression(countOne, Partial, isDistinct = false)
      allBuffers += buf
      buf
    }

    val rewrittenJoinKeys = joinKeys.map(k => keyRewrites.getOrElse(k.canonicalized, k))
    val groupingAttrs =
      (rewrittenJoinKeys.collect { case a: Attribute => a } ++ groupingExps).distinctBy(_.exprId)
    val rawProjectList = (projectList ++ complexJoinKeys).distinctBy(_.exprId)
    val required = AttributeSet(groupingAttrs ++ partialAggs)
    val partialChild =
      collapseTopProject(rawProjectList.filter(e => required.contains(e.toAttribute)), plan)
    val pa = PartialAggregate(groupingAttrs, partialAggs.toSeq, allBuffers.toSeq, partialChild)
    Some(PushResult(
      plan = pa,
      keyRewrites = keyRewrites,
      pushedBuffers = buffersByKey.toMap,
      mults = multAttr.map(nodeId -> _).toSeq,
      pushed = true,
      extraOutputs = pa.output.filterNot(plan.outputSet.contains)))
  }

  private def pullOutJoinKeys(
      name: String,
      joinKeys: Seq[Expression],
      projectList: Seq[NamedExpression],
      groupingExps: Seq[Attribute]): (Map[Expression, Expression], Seq[NamedExpression]) = {
    val groupingAttrSet = AttributeSet(groupingExps)
    val availableGroupingAttrs =
      groupingAttrSet ++ AttributeSet(joinKeys.collect { case a: Attribute => a })
    val groupingAliases = projectList.collect {
      case a: Alias if groupingAttrSet.contains(a.toAttribute) => a
    }

    val complexJoinKeyMap = mutable.LinkedHashMap.empty[Expression, NamedExpression]
    val keyRewrites = mutable.HashMap.empty[Expression, Expression]
    joinKeys.foreach {
      case _: Attribute =>
      case o =>
        val keepOnJoin = o.references.nonEmpty &&
          o.references.subsetOf(availableGroupingAttrs) &&
          (o.references.forall(a => hasExactKeyRepresentation(a.dataType)) ||
            (o.isInstanceOf[KnownFloatingPointNormalized] && o.references.size == 1 &&
              o.semanticEquals(NormalizeFloatingNumbers.normalize(o.references.head))))
        val rewritten = groupingAliases
          .find(a => a.child.semanticEquals(o) && a.dataType == o.dataType)
          .map(_.toAttribute)
          .orElse(Option.when(keepOnJoin)(o))
          .getOrElse {
            complexJoinKeyMap
              .getOrElseUpdate(o.canonicalized, Alias(o, s"_pullout_$name")())
              .toAttribute
          }
        keyRewrites.put(o.canonicalized, rewritten)
    }
    (keyRewrites.toMap, complexJoinKeyMap.values.toSeq)
  }

  private def rewriteFinalAggregate(
      agg: Aggregate,
      rawAggs: Seq[AggregateExpression],
      res: PushResult,
      missingTopAliases: Seq[Alias]): Aggregate = {
    val rewrittenByKey = mutable.HashMap.empty[Expression, AggregateExpression]
    rawAggs.foreach { ae =>
      val key = ae.canonicalized
      rewrittenByKey.getOrElseUpdate(key, {
        val fn = ae.aggregateFunction.asInstanceOf[SplittableAggregate]
        val (ownerIdOpt, bufferAttrsOpt) = res.pushedBuffers.get(key) match {
          case Some((id, bufs)) => (Some(id), Some(bufs))
          case None => (None, None)
        }
        val otherMults = res.mults.collect {
          case (id, attr) if !ownerIdOpt.contains(id) => attr
        }
        ae.copy(aggregateFunction = fn.mergeScaled(bufferAttrsOpt, otherMults), mode = Complete)
      })
    }

    val newAggExprs = agg.aggregateExpressions.map { expr =>
      expr.transformDown {
        case ae: AggregateExpression => rewrittenByKey(ae.canonicalized)
      }.asInstanceOf[NamedExpression]
    }
    val aggRefs = AttributeSet(agg.groupingExpressions ++ newAggExprs)
    val neededAliases = missingTopAliases.filter(a => aggRefs.contains(a.toAttribute))
    val baseOutput = res.plan.output.filter(aggRefs.contains)
    val mergeChild = if (neededAliases.isEmpty && baseOutput == res.plan.output) {
      res.plan
    } else {
      collapseTopProject((baseOutput ++ neededAliases).distinctBy(_.exprId), res.plan)
    }
    agg.copy(aggregateExpressions = newAggExprs, child = mergeChild)
  }

  // ===============================================================================================
  // Set-context (duplicate-agnostic) recursive partial deduplication
  // ===============================================================================================

  private def tryDeduplicateDistinctJoin(
      agg: Aggregate,
      aggExps: Seq[NamedExpression],
      projectListOpt: Option[Seq[NamedExpression]],
      j: Join,
      dppProtected: Set[LogicalPlan]): Option[LogicalPlan] = {
    val supportedType = j.joinType match {
      case Inner | LeftOuter | RightOuter | FullOuter | Cross => true
      case _ => false
    }
    if (supportedType &&
        aggExps.forall(_.collect { case ae: AggregateExpression => ae }.forall(_.isDistinct))) {
      deduplicateJoinChildren(j, dppProtected).map { newJoin =>
        agg.copy(child = projectListOpt.map(Project(_, newJoin)).getOrElse(newJoin))
      }
    } else {
      None
    }
  }

  private def deduplicateSetTree(
      plan: LogicalPlan,
      dppProtected: Set[LogicalPlan]): Option[LogicalPlan] = {
    if (plan.isStreaming || isDppProtected(plan, dppProtected) ||
        hasDirectPartialAggregate(plan)) {
      return None
    }
    val descended = plan match {
      case JoinWithOptionalProject(projOpt, j)
          if projOpt.forall(_.forall(_.deterministic)) &&
            j.condition.forall(_.deterministic) &&
            isSupportedJoin(j) &&
            (j.joinType match {
              case Inner | LeftOuter | RightOuter | FullOuter | Cross => true
              case _ => false
            }) =>
        deduplicateJoinChildren(j, dppProtected).map { newJoin =>
          projOpt.map(Project(_, newJoin)).getOrElse(newJoin)
        }
      case _ => None
    }
    descended.orElse(tryPartialDeduplicate(plan))
  }

  private def deduplicateJoinChildren(
      join: Join,
      dppProtected: Set[LogicalPlan]): Option[Join] = {
    val newLeft = deduplicateSetTree(join.left, dppProtected)
    val newRight = deduplicateSetTree(join.right, dppProtected)
    combineWithBroadcastRollback(
      join, newLeft, newRight, None, None, newLeft.isDefined && newRight.isDefined) { (l, r) =>
      if (l.isEmpty && r.isEmpty) {
        None
      } else {
        val newJoin = join.copy(left = l.getOrElse(join.left), right = r.getOrElse(join.right))
        Option.when(preservesBroadcastPlan(join, newJoin, dppProtected))(newJoin)
      }
    }
  }

  /**
   * Wraps `plan` in a group-only [[PartialAggregate]] over its own output when safe and CBO
   * estimates a worthwhile reduction. Requires non-empty, exact-key, orderable output columns so
   * hash aggregation never collapses distinct `-0.0`/`0.0`, `NaN`, or non-binary-collation values
   * and never falls back to `SortAggregateExec`.
   */
  private def tryPartialDeduplicate(plan: LogicalPlan): Option[PartialAggregate] = {
    if (isAlreadyReduced(plan, ExpressionSet(plan.output))) {
      return None
    }
    val output = plan.output.distinctBy(_.exprId)
    val safeToDeduplicate = output.nonEmpty && output.forall { a =>
      hasExactKeyRepresentation(a.dataType) && RowOrdering.isOrderable(a.dataType)
    }
    if (safeToDeduplicate &&
        meetsBenefitRatio(EstimationUtils.estimateGroupReductionRatio(output, plan))) {
      Some(PartialAggregate(output, Nil, Nil, plan))
    } else {
      None
    }
  }

  // ===============================================================================================
  // Shared helpers, broadcast/DPP protection, and subquery-aware traversal
  // ===============================================================================================

  private object JoinWithOptionalProject {
    def unapply(plan: LogicalPlan): Option[(Option[Seq[NamedExpression]], Join)] = plan match {
      case j: Join => Some((None, j))
      case Project(projectList, j: Join) => Some((Some(projectList), j))
      case _ => None
    }
  }

  private def combineWithBroadcastRollback[T, R](
      join: Join,
      resL: T,
      resR: T,
      unpushedL: => T,
      unpushedR: => T,
      bothPushed: Boolean)(
      combine: (T, T) => Option[R]): Option[R] = {
    combine(resL, resR).orElse {
      if (bothPushed) {
        getBroadcastHashJoinBuildSide(join, conf) match {
          case Some(BuildLeft) => combine(unpushedL, resR)
          case Some(BuildRight) => combine(resL, unpushedR)
          case None => None
        }
      } else {
        None
      }
    }
  }

  private def collapseTopProject(
      upper: Seq[NamedExpression],
      child: LogicalPlan): LogicalPlan = {
    if (upper == child.output) {
      return child
    }
    val collapsed = child match {
      case p: Project =>
        val lowerNeeded = AttributeSet(upper)
        val prunedLower = p.projectList.filter(e => lowerNeeded.contains(e.toAttribute))
        if (CollapseProject.canCollapseExpressions(
            upper, prunedLower, conf.getConf(SQLConf.COLLAPSE_PROJECT_ALWAYS_INLINE))) {
          Project(CollapseProject.buildCleanedProjectList(upper, prunedLower), p.child)
        } else {
          val lowerPlan =
            if (prunedLower == p.child.output) p.child else Project(prunedLower, p.child)
          Project(upper, lowerPlan)
        }
      case _ =>
        Project(upper, child)
    }
    if (collapsed.projectList == collapsed.child.output) collapsed.child else collapsed
  }

  private def partitionBySide[T](
      items: Seq[T],
      leftOutput: AttributeSet,
      rightOutput: AttributeSet)(
      refs: T => AttributeSet): (Seq[T], Seq[T], Seq[T]) = {
    val (leftItems, rest) = items.partition(refs(_).subsetOf(leftOutput))
    val (rightItems, remaining) = rest.partition(refs(_).subsetOf(rightOutput))
    (leftItems, rightItems, remaining)
  }

  private def canPushUnconditionally(expr: Expression): Boolean =
    expr.deterministic && !expr.containsPattern(PLAN_EXPRESSION) && !expr.exists {
      case _: AttributeReference | _: Literal | _: ResolvedCollation |
           _: If | _: CaseWhen | _: Upper | _: Lower => false
      case e => !ExprUtils.isTotalOperator(e)
    }

  private def hasDirectPartialAggregate(plan: LogicalPlan): Boolean = plan match {
    case _: PartialAggregate => true
    case _: Aggregate => false
    case Project(_, child) => hasDirectPartialAggregate(child)
    // A `PartialAggregate` on the right side of `LeftSemi`/`LeftAnti` only deduplicates the
    // semi-join filter input and does not affect the left output stream feeding an outer Aggregate.
    case Join(left, _, LeftSemiOrAnti(_), _, _) => hasDirectPartialAggregate(left)
    case j: Join => hasDirectPartialAggregate(j.left) || hasDirectPartialAggregate(j.right)
    case _ => false
  }

  private def meetsBenefitRatio(ratio: Double): Boolean =
    ratio <= conf.partialAggregationOptimizationBenefitRatio

  private def hasExactKeyRepresentation(dataType: DataType): Boolean =
    UnsafeRowUtils.isBinaryStable(dataType) &&
      !NormalizeFloatingNumbers.needNormalize(dataType) &&
      !dataType.existsRecursively(_.isInstanceOf[UserDefinedType[_]])

  private def isAlreadyReduced(plan: LogicalPlan, groupingExps: ExpressionSet): Boolean =
    plan match {
      case _: Aggregate | _: PartialAggregate | Project(_, _: PartialAggregate) => true
      case _ => plan.distinctKeys.exists(_.subsetOf(groupingExps))
    }

  private def isSupportedJoin(join: Join): Boolean =
    !canPlanAsBroadcastHashJoin(join, conf) ||
      join.stats.rowCount.exists { joinCnt =>
        join.children.flatMap(_.stats.rowCount).maxOption.exists(maxCnt => joinCnt > maxCnt * 2)
      }

  private def preservesBroadcastPlan(
      oldJoin: Join,
      newJoin: Join,
      dppProtected: Set[LogicalPlan]): Boolean = {
    getBroadcastHashJoinBuildSide(oldJoin, conf) match {
      case None =>
        getBroadcastHashJoinBuildSide(newJoin, conf) match {
          case Some(BuildLeft) => !isDppProtected(oldJoin.right, dppProtected)
          case Some(BuildRight) => !isDppProtected(oldJoin.left, dppProtected)
          case None => true
        }
      case Some(oldBuildSide) =>
        getBroadcastHashJoinBuildSide(newJoin, conf) match {
          case None => false
          case Some(newBuildSide) if newBuildSide != oldBuildSide =>
            val oldBuildPlan = if (oldBuildSide == BuildLeft) oldJoin.left else oldJoin.right
            !isDppProtected(oldBuildPlan, dppProtected)
          case _ => true
        }
    }
  }

  private def isDppProtected(side: LogicalPlan, dppProtected: Set[LogicalPlan]): Boolean =
    dppProtected.nonEmpty && dppProtected.contains(withoutDppFilters(side).canonicalized)

  private def dppProtectedPlans(plan: LogicalPlan): Set[LogicalPlan] = {
    if (!conf.exchangeReuseEnabled || !plan.containsPattern(DYNAMIC_PRUNING_SUBQUERY)) {
      return Set.empty
    }
    val aqeBroadcast = conf.adaptiveExecutionEnabled &&
      conf.getConf(SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD)
        .getOrElse(conf.autoBroadcastJoinThreshold) >= 0
    val dppCanonical = mutable.HashSet.empty[LogicalPlan]
    val broadcastCandidates = new ArrayBuffer[LogicalPlan]()
    forEachNodeSkippingDpp(plan) {
      case Filter(cond, _) if cond.containsPattern(DYNAMIC_PRUNING_SUBQUERY) =>
        splitConjunctivePredicates(cond).foreach {
          case dpp: DynamicPruningSubquery =>
            dpp.reusablePlans.foreach(p => dppCanonical += withoutDppFilters(p).canonicalized)
          case _ =>
        }
      case j: Join =>
        getBroadcastHashJoinBuildSide(j, conf).foreach {
          case BuildLeft => broadcastCandidates += j.left
          case BuildRight => broadcastCandidates += j.right
        }
        if (aqeBroadcast &&
            getBroadcastBuildSide(j, hintOnly = true, conf).isEmpty &&
            !hintToSortMergeJoin(j.hint) &&
            !hintToShuffleReplicateNL(j.hint) &&
            getShuffleHashJoinBuildSide(j, hintOnly = true, conf).isEmpty) {
          if (canBuildBroadcastLeft(j.joinType) && !hintToNotBroadcastLeft(j.hint)) {
            broadcastCandidates += j.left
          }
          if (canBuildBroadcastRight(j.joinType) && !hintToNotBroadcastRight(j.hint)) {
            broadcastCandidates += j.right
          }
        }
      case _ =>
    }
    if (dppCanonical.isEmpty) {
      return Set.empty
    }
    val result = mutable.HashSet.empty[LogicalPlan]
    def protectTree(p: LogicalPlan): Unit = {
      if (result.add(withoutDppFilters(p).canonicalized)) {
        forEachNonDppSubquery(p)(protectTree)
        p.children.foreach(protectTree)
      }
    }
    broadcastCandidates.foreach { side =>
      if (dppCanonical.contains(withoutDppFilters(side).canonicalized)) {
        protectTree(side)
      }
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

  private def transformUpSkippingDppBuildPlans(
      plan: LogicalPlan,
      cond: TreePatternBits => Boolean)(
      f: PartialFunction[LogicalPlan, LogicalPlan]): LogicalPlan = {
    plan.transformUpWithPruning(cond) {
      case p =>
        val withRewrittenSubqueries = p.transformExpressionsUpWithPruning(t =>
            t.containsPattern(PLAN_EXPRESSION) && cond(t)) {
          case dpp: DynamicPruningSubquery => dpp
          case e: PlanExpression[LogicalPlan @unchecked] =>
            val newSubPlan = transformUpSkippingDppBuildPlans(e.plan, cond)(f)
            if (newSubPlan ne e.plan) e.withNewPlan(newSubPlan) else e
        }
        f.applyOrElse(withRewrittenSubqueries, identity[LogicalPlan])
    }
  }

  private def forEachNodeSkippingDpp(plan: LogicalPlan)(f: LogicalPlan => Unit): Unit = {
    plan.foreach { node =>
      f(node)
      forEachNonDppSubquery(node)(forEachNodeSkippingDpp(_)(f))
    }
  }

  private def forEachNonDppSubquery(plan: LogicalPlan)(f: LogicalPlan => Unit): Unit = {
    if (plan.containsPattern(PLAN_EXPRESSION)) {
      plan.expressions.filter(_.containsPattern(PLAN_EXPRESSION)).foreach(_.foreach {
        case _: DynamicPruningSubquery =>
        case e: PlanExpression[LogicalPlan @unchecked] => f(e.plan)
        case _ =>
      })
    }
  }
}
