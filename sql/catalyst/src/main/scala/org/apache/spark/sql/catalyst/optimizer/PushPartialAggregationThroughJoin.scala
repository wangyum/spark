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
import org.apache.spark.sql.catalyst.optimizer.PushPartialDeduplication._
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{AGGREGATE, JOIN, PLAN_EXPRESSION}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.internal.SQLConf

/**
 * Pushes map-side-only [[PartialAggregate]] operator(s) below one or both sides of an inner
 * equi-join directly beneath an [[Aggregate]] whose aggregate functions are all splittable and
 * each references columns from at most one side:
 *  - Any side whose CBO reduction ratio meets the threshold receives a native `Partial`-mode
 *    [[PartialAggregate]] emitting its own side's aggregation buffers (and, if the opposite side
 *    has non-idempotent aggregates, a `partial_count(1)` row multiplicity).
 *  - This covers pushing the aggregate-owning side (star-join fact table), pushing the opposite
 *    non-aggregate side (e.g. an M:N dimension table with high join-key duplication), or both.
 *  - The outer [[Aggregate]] merges pre-aggregated buffers (and scales by opposite-side
 *    multiplicity when needed) via [[SplittableAggregate]] and [[MergeBuffer]] without introducing
 *    a second logical aggregate operator.
 *
 * Duplicate-agnostic join deduplication (all-`DISTINCT` aggregates over inner/outer/cross joins
 * and `LeftSemi`/`LeftAnti` right sides) is handled separately by [[PushPartialDeduplication]].
 */
object PushPartialAggregationThroughJoin extends Rule[LogicalPlan]
  with AliasHelper
  with JoinSelectionHelper {

  def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.partialAggregationOptimizationEnabled ||
        !conf.useHashAggregation ||
        plan.isInstanceOf[Subquery] ||
        !plan.containsAllPatterns(AGGREGATE, JOIN)) {
      // Defer during `OptimizeSubqueries`'s early per-subquery pass (rooted at `Subquery`) so
      // `MergeSubplans` sees unrewritten sibling subqueries; the main-plan pass traverses them.
      return plan
    }

    val dppProtected = dppProtectedPlans(plan)

    transformUpSkippingDppBuildPlans(plan, _.containsAllPatterns(AGGREGATE, JOIN)) {
      case agg @ Aggregate(groupingExps, aggExps, JoinWithOptionalProject(projectListOpt, j), _)
          if isEligibleForPush(agg, groupingExps, aggExps, projectListOpt, j) =>
        tryPushAggThroughJoin(agg, j, projectListOpt, dppProtected).getOrElse(agg)
    }
  }

  private def isEligibleForPush(
      agg: Aggregate,
      groupingExps: Seq[Expression],
      aggExps: Seq[NamedExpression],
      projectListOpt: Option[Seq[NamedExpression]],
      j: Join): Boolean = {
    !agg.isStreaming &&
      !j.children.exists(_.isInstanceOf[PartialAggregate]) &&
      isSupportedJoin(j) &&
      groupingExps.forall(_.deterministic) &&
      aggExps.forall(_.deterministic) &&
      projectListOpt.forall(_.forall(_.deterministic))
  }

  private case class SplitAgg(expr: AggregateExpression, spec: SplittableAggregate)

  private case class JoinSideInfo(
      name: String,
      plan: LogicalPlan,
      joinKeys: Seq[Expression],
      projectList: Seq[NamedExpression],
      groupingExps: Seq[Attribute],
      colAggs: Seq[SplitAgg])

  private case class PartialSideSpec(
      partialAggExprs: Seq[AggregateExpression],
      bufferAttrs: Seq[Attribute],
      buffersByKey: Map[Expression, Seq[Attribute]],
      multAttr: Option[Attribute])

  private case class PushedJoinSide(
      plan: LogicalPlan,
      joinKeys: Seq[Expression],
      spec: Option[PartialSideSpec])

  private def tryPushAggThroughJoin(
      agg: Aggregate,
      join: Join,
      projectListOpt: Option[Seq[NamedExpression]],
      dppProtected: Set[LogicalPlan]): Option[LogicalPlan] = {
    join match {
      case ExtractEquiJoinKeys(Inner, leftKeys, rightKeys, None, _, _, _, _)
          if join.condition.forall(_.deterministic) &&
            !join.condition.exists(_.containsPattern(PLAN_EXPRESSION)) &&
            ExtractEquiJoinKeys.nullSafeKeysWithNullDefault(leftKeys).isEmpty &&
            agg.groupingExpressions.forall(_.isInstanceOf[Attribute]) =>
        val rawAggs = agg.aggregateExpressions.flatMap(_.collect {
          case ae: AggregateExpression => ae
        })
        val splitAggs = rawAggs.flatMap(ae => SplittableAggregate.unapply(ae).map(SplitAgg(ae, _)))
        if (splitAggs.size == rawAggs.size) {
          pushAggThroughJoin(
            agg, splitAggs, projectListOpt, leftKeys, rightKeys, join, dppProtected)
        } else {
          None
        }
      case _ => None
    }
  }

  private def pushAggThroughJoin(
      agg: Aggregate,
      splitAggs: Seq[SplitAgg],
      projectListOpt: Option[Seq[NamedExpression]],
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      join: Join,
      dppProtected: Set[LogicalPlan]): Option[LogicalPlan] = {
    // Stage 1: Partition projections, aggregates, and grouping keys cleanly by join side.
    val projectList = projectListOpt.getOrElse(join.output)
    val joinConditionRefs = join.condition.map(_.references.toSeq).getOrElse(Nil)
    // Keep reference-free aliases (e.g. literal or scalar-subquery grouping keys) above the join.
    val (noRefProjectList, refProjectList) =
      (joinConditionRefs ++ projectList).distinctBy(_.exprId).partition(_.references.isEmpty)
    val (leftProjectList, rightProjectList, remainingProjectList) =
      partitionBySide(refProjectList, join.left.outputSet, join.right.outputSet)(_.references)
    if (remainingProjectList.nonEmpty) {
      return None
    }

    val leftOut = AttributeSet(leftProjectList.map(_.toAttribute))
    val rightOut = AttributeSet(rightProjectList.map(_.toAttribute))
    // Every column-referencing aggregate must belong strictly to one side; zero-ref aggregates
    // (e.g. COUNT(*)) are assigned to a pushed side once benefit ratios are computed.
    val (noRefAggs, colAggs) = splitAggs.partition(_.expr.references.isEmpty)
    val (leftColAggs, rightColAggs, crossSideAggs) =
      partitionBySide(colAggs, leftOut, rightOut)(_.expr.references)
    if (crossSideAggs.nonEmpty) {
      return None
    }

    // Zero-ref aggregates evaluate before the join on a pushed side, so validate safety and buffer
    // mutability up front.
    if (!noRefAggs.forall(_.expr.aggregateFunction.children.forall(canPushUnconditionally))) {
      return None
    }
    val noRefBufAttrs = noRefAggs.flatMap(_.spec.targetFunction.aggBufferAttributes)
    if (!Aggregate.isAggregateBufferMutable(DataTypeUtils.fromAttributes(noRefBufAttrs))) {
      return None
    }

    val (leftGroupingExps, rightGroupingExps, _) = partitionBySide(
      agg.groupingExpressions.map(_.asInstanceOf[Attribute]), leftOut, rightOut)(_.references)
    val leftSide =
      JoinSideInfo("left", join.left, leftKeys, leftProjectList, leftGroupingExps, leftColAggs)
    val rightSide =
      JoinSideInfo("right", join.right, rightKeys, rightProjectList, rightGroupingExps,
        rightColAggs)

    // Stage 2: Decide which side(s) are eligible and worthwhile to partially aggregate.
    val leftBenefit = eligibleBenefitRatio(leftSide, dppProtected)
    val rightBenefit = eligibleBenefitRatio(rightSide, dppProtected)
    if (leftBenefit.isEmpty && rightBenefit.isEmpty) {
      return None
    }

    // Stage 3 & 4: Build pushed PartialAggregate side(s), verify broadcast join choice survives,
    // and rewrite the outer Aggregate via SplittableAggregate / MergeBuffer.
    def tryBuild(pushLeft: Boolean, pushRight: Boolean): Option[LogicalPlan] = {
      val assignNoRefToLeft = if (pushLeft && pushRight) {
        leftBenefit.get <= rightBenefit.get
      } else {
        pushLeft
      }
      val leftAggs = if (assignNoRefToLeft) leftColAggs ++ noRefAggs else leftColAggs
      val rightAggs = if (assignNoRefToLeft) rightColAggs else rightColAggs ++ noRefAggs

      val pushedLeft = rewriteJoinSide(
        leftSide, leftAggs, pushLeft,
        needMult = pushLeft && rightAggs.exists(_.spec.needsMultiplicity))
      val pushedRight = rewriteJoinSide(
        rightSide, rightAggs, pushRight,
        needMult = pushRight && leftAggs.exists(_.spec.needsMultiplicity))
      val newCond = pushedLeft.joinKeys.zip(pushedRight.joinKeys)
        .map { case (l, r) => EqualTo(l, r): Expression }.reduceLeftOption(And)
      val newJoin = join.copy(left = pushedLeft.plan, right = pushedRight.plan, condition = newCond)
      if (!preservesBroadcastPlan(join, newJoin, dppProtected)) {
        return None
      }

      // Keep reference-free aliases and any unpushed side's own aliases above the join so throwing
      // projections on them (e.g. `CAST(dim.s AS INT)`) are never evaluated on unmatched rows.
      val baseProjectListOpt = Option.when(
        noRefProjectList.nonEmpty ||
          (!pushLeft && leftProjectList.exists(_.isInstanceOf[Alias])) ||
          (!pushRight && rightProjectList.exists(_.isInstanceOf[Alias]))) {
        ((if (pushLeft) pushedLeft.plan.output else leftProjectList) ++
          (if (pushRight) pushedRight.plan.output else rightProjectList) ++
          noRefProjectList).distinctBy(_.exprId)
      }

      Some(rewriteFinalAggregate(
        agg, splitAggs, leftAggs, pushedLeft, pushedRight, newJoin, baseProjectListOpt))
    }

    val pushLeft = leftBenefit.isDefined
    val pushRight = rightBenefit.isDefined
    tryBuild(pushLeft, pushRight).orElse {
      if (pushLeft && pushRight) {
        // Both sides are eligible (so neither is DPP-protected); failure means pushing the
        // broadcast build side widened it past `autoBroadcastJoinThreshold`. Keep only the probe
        // side pushed so BroadcastHashJoin survives.
        getBroadcastHashJoinBuildSide(join, conf) match {
          case Some(BuildLeft) => tryBuild(false, true)
          case Some(BuildRight) => tryBuild(true, false)
          case None => None
        }
      } else {
        None
      }
    }
  }

  private def eligibleBenefitRatio(
      side: JoinSideInfo,
      dppProtected: Set[LogicalPlan]): Option[Double] = {
    if (isDppProtected(side.plan, dppProtected) ||
        !side.joinKeys.forall(canPushUnconditionally) ||
        !side.projectList.forall(e => canPushUnconditionally(trimAliases(e))) ||
        !side.colAggs.forall(_.expr.aggregateFunction.children.forall(canPushUnconditionally))) {
      return None
    }
    // Guard against SortAggregateExec fallback (e.g. MIN/MAX/FIRST/LAST on StringType): a pushed
    // SortAggregateExec adds a full local SortExec with no adaptive partial aggregation bypass.
    val bufAttrs = side.colAggs.flatMap(_.spec.targetFunction.aggBufferAttributes)
    if (!Aggregate.supportsHashAggregate(bufAttrs, side.joinKeys ++ side.groupingExps)) {
      return None
    }
    // Resolve grouping attributes through `side.projectList` back to underlying expressions of
    // `side.plan` before checking uniqueness or column stats.
    val groupSet = AttributeSet(side.groupingExps)
    val underlyingGroupingExps = side.projectList.filter(ne => groupSet.contains(ne.toAttribute))
    val unwrappedGroupExps = underlyingGroupingExps.map {
      case Alias(child, _) => child
      case other => other
    }
    if (isAlreadyReduced(side.plan, ExpressionSet(side.joinKeys ++ unwrappedGroupExps))) {
      return None
    }
    val ratio = EstimationUtils.estimateGroupReductionRatio(
      AttributeSet(side.joinKeys ++ underlyingGroupingExps).toSeq, side.plan)
    if (meetsBenefitRatio(ratio)) Some(ratio) else None
  }

  private def rewriteJoinSide(
      side: JoinSideInfo,
      sideAggs: Seq[SplitAgg],
      push: Boolean,
      needMult: Boolean): PushedJoinSide = {
    if (!push) {
      PushedJoinSide(side.plan, side.joinKeys, None)
    } else {
      val (newJoinKeys, complexJoinKeys) = pullOutJoinKeys(side)
      val spec = buildPartialSideSpec(sideAggs, needMult)
      val groupingAttrs =
        (newJoinKeys.collect { case a: Attribute => a } ++ side.groupingExps).distinctBy(_.exprId)
      val rawProjectList = (side.projectList ++ complexJoinKeys).distinctBy(_.exprId)
      val required = AttributeSet(groupingAttrs ++ spec.partialAggExprs)
      val prunedList = rawProjectList.filter(e => required.contains(e.toAttribute))
      val partialChild = collapseTopProject(prunedList, side.plan)
      val pa = PartialAggregate(groupingAttrs, spec.partialAggExprs, spec.bufferAttrs, partialChild)
      PushedJoinSide(pa, newJoinKeys, Some(spec))
    }
  }

  private def pullOutJoinKeys(side: JoinSideInfo): (Seq[Expression], Seq[NamedExpression]) = {
    val groupingAttrSet = AttributeSet(side.groupingExps)
    val availableGroupingAttrs =
      groupingAttrSet ++ AttributeSet(side.joinKeys.collect { case a: Attribute => a })
    val groupingAliases = side.projectList.collect {
      case a: Alias if groupingAttrSet.contains(a.toAttribute) => a
    }

    val complexJoinKeyMap = mutable.LinkedHashMap.empty[Expression, NamedExpression]
    val newJoinKeys = side.joinKeys.map {
      case a: Attribute => a
      case o =>
        // 1. Reuse an existing grouping-key alias (e.g. from `PullOutGroupingExpressions`).
        // 2. Keep `o` directly on the join when all its references are already exact grouping
        //    attributes, or when `o` is `NormalizeFloatingNumbers.normalize(a)` for a grouping
        //    attribute `a` (`PartialAggregate` planning normalizes floating-point grouping keys
        //    with the same idempotent expression), keeping join and Aggregate partitioning aligned.
        // 3. Otherwise pull `o` out once per distinct canonicalized expression.
        val keepOnJoin = o.references.nonEmpty &&
          o.references.subsetOf(availableGroupingAttrs) &&
          (o.references.forall(a => hasExactKeyRepresentation(a.dataType)) ||
            (o.isInstanceOf[KnownFloatingPointNormalized] && o.references.size == 1 &&
              o.semanticEquals(NormalizeFloatingNumbers.normalize(o.references.head))))
        groupingAliases
          .find(a => a.child.semanticEquals(o) && a.dataType == o.dataType)
          .map(_.toAttribute)
          .orElse(Option.when(keepOnJoin)(o))
          .getOrElse {
            complexJoinKeyMap
              .getOrElseUpdate(o.canonicalized, Alias(o, s"_pullout_${side.name}")())
              .toAttribute
          }
    }
    (newJoinKeys, complexJoinKeyMap.values.toSeq)
  }

  private def buildPartialSideSpec(
      sideAggs: Seq[SplitAgg],
      needMult: Boolean): PartialSideSpec = {
    val partialAggs = new ArrayBuffer[AggregateExpression]()
    val allBuffers = new ArrayBuffer[Attribute]()
    val buffersByKey = mutable.LinkedHashMap.empty[Expression, Seq[Attribute]]

    def addPartialAgg(ae: AggregateExpression, targetFn: DeclarativeAggregate): Seq[Attribute] = {
      buffersByKey.getOrElseUpdate(ae.canonicalized, {
        val partialAe = ae.copy(aggregateFunction = targetFn, mode = Partial)
        val bufferAttrs = targetFn.aggBufferAttributes.map(_.newInstance())
        partialAggs += partialAe
        allBuffers ++= bufferAttrs
        bufferAttrs
      })
    }

    sideAggs.foreach(sa => addPartialAgg(sa.expr, sa.spec.targetFunction))
    val multAttr = Option.when(needMult) {
      val countOne = Count(Literal(1))
      addPartialAgg(AggregateExpression(countOne, Complete, isDistinct = false), countOne).head
    }
    PartialSideSpec(partialAggs.toSeq, allBuffers.toSeq, buffersByKey.toMap, multAttr)
  }

  private def rewriteFinalAggregate(
      agg: Aggregate,
      splitAggs: Seq[SplitAgg],
      leftAggs: Seq[SplitAgg],
      pushedLeft: PushedJoinSide,
      pushedRight: PushedJoinSide,
      newJoin: Join,
      baseProjectListOpt: Option[Seq[NamedExpression]]): Aggregate = {
    val leftAggKeySet = leftAggs.map(_.expr.canonicalized).toSet
    val leftMultAttr = pushedLeft.spec.flatMap(_.multAttr)
    val rightMultAttr = pushedRight.spec.flatMap(_.multAttr)

    // Materialize shared non-leaf expressions once in deterministic order: layer 1 holds unpushed
    // single-row aggregate children (`_single_row_input`), layer 2 holds scaled buffer expressions
    // referenced more than once in `mergeExpressions` (`_merged_buf`). Precompute `rewrittenByKey`
    // eagerly so lazy `aggregateExpressions` never skip alias population.
    val inputAliases = mutable.LinkedHashMap.empty[Expression, Alias]
    val bufferAliases = mutable.LinkedHashMap.empty[Expression, Alias]
    val rewrittenByKey = mutable.HashMap.empty[Expression, AggregateExpression]

    def materializeInput(e: Expression): Attribute =
      inputAliases.getOrElseUpdate(e.canonicalized, Alias(e, "_single_row_input")()).toAttribute
    def materializeBuffer(e: Expression): Attribute =
      bufferAliases.getOrElseUpdate(e.canonicalized, Alias(e, "_merged_buf")()).toAttribute

    splitAggs.foreach { case SplitAgg(ae, aggSpec) =>
      val key = ae.canonicalized
      rewrittenByKey.getOrElseUpdate(key, {
        val (sideSpecOpt, otherMultAttr) = if (leftAggKeySet.contains(key)) {
          (pushedLeft.spec, rightMultAttr)
        } else {
          (pushedRight.spec, leftMultAttr)
        }
        val newFn = sideSpecOpt match {
          case Some(spec) =>
            val multOpt = if (aggSpec.needsMultiplicity) otherMultAttr else None
            aggSpec.mergeFromPartial(spec.buffersByKey(key), multOpt, materializeBuffer)
          case None if !aggSpec.needsMultiplicity =>
            ae.aggregateFunction
          case None =>
            aggSpec.mergeFromSingleRow(otherMultAttr.get, materializeInput, materializeBuffer)
        }
        ae.copy(aggregateFunction = newFn, mode = Complete)
      })
    }

    val newAggExprs = agg.aggregateExpressions.map { expr =>
      expr.transformDown {
        case ae: AggregateExpression => rewrittenByKey(ae.canonicalized)
      }.asInstanceOf[NamedExpression]
    }
    val aggRefs = AttributeSet(agg.groupingExpressions ++ newAggExprs)
    // Prune and build only the Project(s) directly above `newJoin`, never running whole-plan
    // `ColumnPruning` into `newJoin`'s children (which could reshape a DPP build plan).
    val layer1Needed = aggRefs ++ AttributeSet(bufferAliases.values)
    val baseNeeded = layer1Needed ++ AttributeSet(inputAliases.values)
    val basePlan = baseProjectListOpt match {
      case Some(baseList) =>
        collapseTopProject(baseList.filter(e => baseNeeded.contains(e.toAttribute)), newJoin)
      case None => newJoin
    }
    val layer1Plan = if (inputAliases.isEmpty) {
      basePlan
    } else {
      collapseTopProject(
        basePlan.output.filter(layer1Needed.contains) ++ inputAliases.values, basePlan)
    }
    val mergeChild = if (bufferAliases.isEmpty) {
      if (layer1Plan.output.forall(aggRefs.contains)) layer1Plan
      else collapseTopProject(layer1Plan.output.filter(aggRefs.contains), layer1Plan)
    } else {
      collapseTopProject(
        layer1Plan.output.filter(aggRefs.contains) ++ bufferAliases.values, layer1Plan)
    }
    agg.copy(aggregateExpressions = newAggExprs, child = mergeChild)
  }

  // Locally collapses a newly-created `Project(upper, child)` with an immediate `Project` child
  // (and strips a no-op identity `Project`) without recursing into deeper descendants.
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

  /**
   * Whether `expr` is safe to evaluate on every row of a pushed join side before the inner join
   * filters any rows out. Delegates to [[ExprUtils.isTotalOperator]] and also accepts
   * `If`/`CaseWhen` and `Upper`/`Lower` when all children qualify; those stay outside
   * `ExprUtils.canEvaluateUnconditionally` so `ConstantPropagation` and
   * `InferFiltersFromConstraints` keep their existing invariants.
   */
  private def canPushUnconditionally(expr: Expression): Boolean =
    expr.deterministic && !expr.containsPattern(PLAN_EXPRESSION) && !expr.exists {
      case _: AttributeReference | _: Literal | _: ResolvedCollation |
           _: If | _: CaseWhen | _: Upper | _: Lower => false
      case e => !ExprUtils.isTotalOperator(e)
    }
}
