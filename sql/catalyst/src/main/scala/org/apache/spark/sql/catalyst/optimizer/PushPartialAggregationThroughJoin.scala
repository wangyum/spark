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

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils.estimateGroupReductionRatio
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern._
import org.apache.spark.sql.catalyst.trees.TreePatternBits
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, Decimal, DecimalType, DoubleType, UserDefinedType}

/**
 * Single-pass N-way map-side [[PartialAggregate]] pushdown through join trees:
 *  - **Multiset context**: beneath an [[Aggregate]] whose aggregate functions all implement
 *    [[SplittableAggregate]], pushes map-side [[PartialAggregate]]s through equi-join trees
 *    (`Inner` both sides; `LeftOuter`/`LeftSemi`/`LeftAnti` left preserved side; `RightOuter`
 *    right preserved side) guided by two principles:
 *    1. *Shuffle-Boundary Principle*: stop at the top of a non-expanding `BroadcastHashJoin`
 *       pipeline (directly below the enclosing shuffle boundary) unless a deeper shuffle or
 *       expanding join lies on its probe side, so dimension filters run first and high-NDV FK
 *       keys are replaced by low-NDV dimension keys before hashing and shuffling.
 *    2. *Locality Theorem of Multiplicity*: a pushed node `P` with column aggregates `A_col(P)`
 *       emits `partial_count(1)` iff `totalMultAggs -- A_col(P)` is non-empty, independent of
 *       sibling pushes or local broadcast rollbacks. Post-join merging and multiplicity scaling
 *       are encapsulated inside [[MergeBuffer]].
 *  - **Set (duplicate-agnostic) context**: recursively pushes group-only [[PartialAggregate]]
 *    deduplicators through `Inner`, outer, or `Cross` join subtrees beneath non-broadcast
 *    `LeftSemi`/`LeftAnti` right children and beneath `DISTINCT`-only / all-`DISTINCT` aggregates.
 */
object PushPartialAggregationThroughJoin extends Rule[LogicalPlan]
  with AliasHelper
  with PredicateHelper
  with JoinSelectionHelper {

  private val targetPattern: TreePatternBits => Boolean = p =>
    p.containsPattern(LEFT_SEMI_OR_ANTI_JOIN) || p.containsAllPatterns(AGGREGATE, JOIN)

  def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.partialAggregationOptimizationEnabled ||
        !conf.useHashAggregation ||
        plan.isInstanceOf[Subquery] ||
        !targetPattern(plan)) {
      // Defer during `OptimizeSubqueries`'s early per-subquery pass (rooted at `Subquery`) so
      // `MergeSubplans` sees unrewritten sibling subqueries; the main-plan pass traverses them.
      return plan
    }

    val dppProtected = dppProtectedPlans(plan)
    transformUpSkippingDppBuildPlans(plan, targetPattern) {
      case j @ Join(_, right, LeftSemiOrAnti(_), condition, _)
          if !j.isStreaming &&
            condition.forall(_.deterministic) &&
            !canPlanAsBroadcastHashJoin(j, conf) =>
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
      containsShuffleOrExpandingJoin(j) &&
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

  /** Root context shared across a single-pass join-tree pushdown. */
  private class AggContext(
      topProjList: Seq[NamedExpression],
      groupAttrs: Seq[Attribute],
      val distinctAggs: Seq[AggregateExpression],
      val dppProtected: Set[LogicalPlan]) {
    val aliasNodes: AttributeMap[Alias] = getAliasMap(topProjList)
    val unwrappedRootGroups: ExpressionSet = ExpressionSet(
      groupAttrs.map(g => aliasNodes.get(g).map(_.child).getOrElse(g)))
    val totalMultAggKeys: Set[Expression] = distinctAggs.collect {
      case ae if ae.aggregateFunction.asInstanceOf[SplittableAggregate].needsMultiplicity =>
        ae.canonicalized
    }.toSet

    private def expandRefs(e: Expression): AttributeSet = replaceAlias(e, aliasNodes).references

    private val refGroups: Seq[(Attribute, AttributeSet)] =
      groupAttrs.map(g => g -> expandRefs(g)).filter(_._2.nonEmpty)
    private val refAggs: Seq[(AggregateExpression, AttributeSet)] =
      distinctAggs.map(ae => ae -> expandRefs(ae)).filter(_._2.nonEmpty)

    def groupFor(out: AttributeSet): Seq[(Attribute, AttributeSet)] =
      refGroups.filter(_._2.subsetOf(out))
    def aggsFor(out: AttributeSet): Seq[(AggregateExpression, AttributeSet)] =
      refAggs.filter(_._2.subsetOf(out))
    def aliasesFor(attrs: AttributeSet): Seq[Alias] =
      topProjList.collect { case a: Alias if attrs.contains(a.toAttribute) => a }

    private var nextNodeId = 0
    def freshId(): Int = { val id = nextNodeId; nextNodeId += 1; id }
  }

  private case class PushResult(
      plan: LogicalPlan,
      keyRewrites: Map[Expression, Expression] = Map.empty,
      // Keyed by `colAgg.canonicalized` (each column aggregate maps to at most one pushed node).
      pushedBuffers: Map[Expression, (Int, Seq[Attribute])] = Map.empty,
      mults: Seq[(Int, Attribute)] = Nil)

  private def tryPushAggThroughJoinTree(
      agg: Aggregate,
      topJoin: Join,
      topProjOpt: Option[Seq[NamedExpression]],
      dppProtected: Set[LogicalPlan]): Option[LogicalPlan] = {
    if (!agg.groupingExpressions.forall(_.isInstanceOf[Attribute])) {
      return None
    }
    val distinctAggs = agg.aggregateExpressions
      .flatMap(_.collect { case ae: AggregateExpression => ae })
      .distinctBy(_.canonicalized)
    // Non-Inner distinct-only joins (e.g. LeftOuter/FullOuter/Cross with no aggregates) defer to
    // `tryDeduplicateDistinctJoin` so both sides can be deduplicated.
    if (distinctAggs.exists(SplittableAggregate.unapply(_).isEmpty) ||
        (distinctAggs.isEmpty && topJoin.joinType != Inner)) {
      return None
    }
    val topProjList = topProjOpt.getOrElse(topJoin.output).distinctBy(_.exprId)
    val groupAttrs = agg.groupingExpressions.map(_.asInstanceOf[Attribute])
    val ctx = new AggContext(topProjList, groupAttrs, distinctAggs, dppProtected)

    pushIntoJoin(topJoin, Nil, ctx.unwrappedRootGroups, "", ctx).map { res =>
      val missingTopAliases = topProjList.collect {
        case a: Alias if !res.plan.outputSet.contains(a.toAttribute) => a
      }
      rewriteFinalAggregate(agg, distinctAggs, res, missingTopAliases)
    }
  }

  private def pushSubtree(
      plan: LogicalPlan,
      parentKeys: Seq[Expression],
      equivGroups: ExpressionSet,
      canStopHere: Boolean,
      name: String,
      ctx: AggContext): Option[PushResult] = {
    if (isDppProtected(plan, ctx.dppProtected)) {
      None
    } else {
      pushIntoJoin(plan, parentKeys, equivGroups, name, ctx)
        .orElse(Option.when(canStopHere)(
          tryPushNode(plan, parentKeys, equivGroups, name, ctx)).flatten)
    }
  }

  private def pushIntoJoin(
      plan: LogicalPlan,
      parentKeys: Seq[Expression],
      equivGroups: ExpressionSet,
      name: String,
      ctx: AggContext): Option[PushResult] = {
    val (innerProjOpt, j) = plan match {
      case JoinWithOptionalProject(projOpt, join)
          if projOpt.forall(_.forall(_.isInstanceOf[Attribute])) =>
        (projOpt, join)
      case _ => return None
    }
    val (jt, lKeys, rKeys) = SplittableEquiJoin.unapply(j).getOrElse(return None)
    val lOut = j.left.outputSet
    val rOut = j.right.outputSet
    def fitsOneSide(refs: AttributeSet): Boolean = refs.subsetOf(lOut) || refs.subsetOf(rOut)
    val canSplit =
      parentKeys.forall(k => fitsOneSide(k.references)) &&
        ctx.groupFor(j.outputSet).forall { case (_, refs) => fitsOneSide(refs) } &&
        ctx.aggsFor(j.outputSet).forall { case (_, refs) => fitsOneSide(refs) }
    if (!canSplit) {
      return None
    }

    val isShuffleBoundary = isShuffleOrExpandingJoin(j)
    val (allowLeft, allowRight) = allowedJoinSides(j, jt, isShuffleBoundary)
    if (!allowLeft && !allowRight) {
      return None
    }
    val nextEquiv = propagateEquivGroups(jt, lKeys, rKeys, equivGroups)
    val (lParentKeys, rParentKeys) = parentKeys.partition(_.references.subsetOf(lOut))
    val resL = Option.when(allowLeft) {
      pushSubtree(
        j.left, lParentKeys ++ lKeys, nextEquiv, isShuffleBoundary,
        if (name.isEmpty) "left" else s"${name}_l", ctx)
    }.flatten
    val resR = Option.when(allowRight) {
      pushSubtree(
        j.right, rParentKeys ++ rKeys, nextEquiv, isShuffleBoundary,
        if (name.isEmpty) "right" else s"${name}_r", ctx)
    }.flatten
    val wrapperAttrs = innerProjOpt.map(_.map(_.asInstanceOf[Attribute]))
    rebuildJoin(j, wrapperAttrs, lKeys, rKeys, resL, resR, ctx.dppProtected)
  }

  /**
   * Propagates root grouping-expression equivalences across `Inner` equi-join keys (where
   * `lk == rk` holds on every surviving row). Outer joins are intentionally excluded because
   * unmatched keys collapse to a single `NULL` group on the null-supplying side.
   */
  private def propagateEquivGroups(
      jt: JoinType,
      lKeys: Seq[Expression],
      rKeys: Seq[Expression],
      equivGroups: ExpressionSet): ExpressionSet = {
    if (jt != Inner || equivGroups.isEmpty) {
      equivGroups
    } else {
      val added = lKeys.zip(rKeys).flatMap { case (lk, rk) =>
        (equivGroups.contains(lk), equivGroups.contains(rk)) match {
          case (true, false) => Some(rk)
          case (false, true) => Some(lk)
          case _ => None
        }
      }
      if (added.isEmpty) equivGroups else equivGroups ++ added
    }
  }

  private def splittableSides(jt: JoinType): (Boolean, Boolean) = jt match {
    case Inner => (true, true)
    case LeftOuter | LeftSemi | LeftAnti => (true, false)
    case RightOuter => (false, true)
    case _ => (false, false)
  }

  private def allowedJoinSides(
      j: Join,
      jt: JoinType,
      isShuffleBoundary: Boolean): (Boolean, Boolean) = {
    val (sideLeft, sideRight) = splittableSides(jt)
    // Shuffle-Boundary Principle: never descend into a non-expanding BHJ build side, and only
    // descend into its probe side if a deeper shuffle or expanding join lies beneath it.
    val (bhjLeft, bhjRight) = if (isShuffleBoundary) {
      (true, true)
    } else {
      getBroadcastHashJoinBuildSide(j, conf) match {
        case Some(BuildLeft) => (false, containsShuffleOrExpandingJoin(j.right))
        case Some(BuildRight) => (containsShuffleOrExpandingJoin(j.left), false)
        case None => (true, true)
      }
    }
    (sideLeft && bhjLeft, sideRight && bhjRight)
  }

  private def rebuildJoin(
      j: Join,
      wrapperAttrs: Option[Seq[Attribute]],
      lKeys: Seq[Expression],
      rKeys: Seq[Expression],
      resL: Option[PushResult],
      resR: Option[PushResult],
      dppProtected: Set[LogicalPlan]): Option[PushResult] = {
    combineWithBroadcastRollback(j, resL, resR) { (optL, optR) =>
      val rL = optL.getOrElse(PushResult(j.left))
      val rR = optR.getOrElse(PushResult(j.right))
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
      Option.when(preservesBroadcastPlan(j, newJoin, dppProtected)) {
        val outPlan = wrapperAttrs match {
          case Some(origAttrs) =>
            val extra = newJoin.output.filterNot(j.outputSet.contains)
            val kept = (origAttrs.filter(newJoin.outputSet.contains) ++ extra).distinctBy(_.exprId)
            if (kept == newJoin.output) newJoin else Project(kept, newJoin)
          case None => newJoin
        }
        PushResult(
          plan = outPlan,
          keyRewrites = rL.keyRewrites ++ rR.keyRewrites,
          pushedBuffers = rL.pushedBuffers ++ rR.pushedBuffers,
          mults = rL.mults ++ rR.mults)
      }
    }
  }

  private def tryPushNode(
      plan: LogicalPlan,
      joinKeys: Seq[Expression],
      equivGroups: ExpressionSet,
      name: String,
      ctx: AggContext): Option[PushResult] = {
    val planGroup = ctx.groupFor(plan.outputSet).map(_._1)
    val planAggs = ctx.aggsFor(plan.outputSet).map(_._1)
    val neededAliases = ctx.aliasesFor(AttributeSet(planGroup ++ planAggs))
    if (!joinKeys.forall(canPushUnconditionally) ||
        !neededAliases.forall(a => canPushUnconditionally(a.child)) ||
        !planAggs.forall(_.aggregateFunction.children.forall(canPushUnconditionally))) {
      return None
    }
    val aggTargets = planAggs.map { ae =>
      (ae, ae.aggregateFunction.asInstanceOf[SplittableAggregate].partialAggregateFunction)
    }
    val bufAttrs = aggTargets.flatMap(_._2.aggBufferAttributes)
    if (!Aggregate.supportsHashAggregate(bufAttrs, joinKeys ++ planGroup)) {
      return None
    }
    val nodeGroupExps = effectiveGroupingExps(joinKeys, planGroup, ctx)
    if (isAlreadyReduced(plan, nodeGroupExps)) {
      return None
    }
    val ratio = estimateNodeReductionRatio(nodeGroupExps, plan)
    if (!meetsBenefitRatio(
        ratio,
        allowMissingStats = planAggs.nonEmpty && nodeGroupExps.subsetOf(equivGroups))) {
      return None
    }

    val nodeId = ctx.freshId()
    val ownedKeys = planAggs.map(_.canonicalized).toSet
    val needMult = ctx.totalMultAggKeys.exists(!ownedKeys.contains(_))
    val (keyRewrites, complexJoinKeys) = pullOutJoinKeys(name, joinKeys, neededAliases, planGroup)

    val aggEntries = aggTargets.map { case (ae, targetFn) =>
      (ae.canonicalized,
        ae.copy(aggregateFunction = targetFn, mode = Partial),
        targetFn.aggBufferAttributes.map(_.newInstance()))
    }
    val multEntry = Option.when(needMult) {
      val countOne = Count(Literal(1))
      (AggregateExpression(countOne, Partial, isDistinct = false),
        countOne.aggBufferAttributes.head.newInstance())
    }
    val partialAggs = aggEntries.map(_._2) ++ multEntry.map(_._1)
    val allBuffers = aggEntries.flatMap(_._3) ++ multEntry.map(_._2)
    val rewrittenJoinKeys = joinKeys.map(k => keyRewrites.getOrElse(k.canonicalized, k))
    val groupingAttrs =
      (rewrittenJoinKeys.collect { case a: Attribute => a } ++ planGroup).distinctBy(_.exprId)
    val required = AttributeSet(groupingAttrs ++ partialAggs)
    val childProj = (plan.output.filter(required.contains) ++
      neededAliases.filter(a => required.contains(a.toAttribute)) ++
      complexJoinKeys).distinctBy(_.exprId)
    val pa = PartialAggregate(
      groupingAttrs, partialAggs, allBuffers, collapseTopProject(childProj, plan))
    Some(PushResult(
      plan = pa,
      keyRewrites = keyRewrites,
      pushedBuffers = aggEntries.map { case (key, _, bufs) => key -> (nodeId, bufs) }.toMap,
      mults = multEntry.map(e => nodeId -> e._2).toSeq))
  }

  private def estimateNodeReductionRatio(
      nodeGroupExps: ExpressionSet,
      plan: LogicalPlan): Option[Double] = {
    estimateGroupReductionRatio(AttributeSet(nodeGroupExps.toSeq).toSeq, plan).flatMap { r =>
      val bareAttrs = AttributeSet(nodeGroupExps.collect { case a: Attribute => a })
      // A grouping expression `f(x)` from above the join (e.g. `id % 5`) only yields an upper
      // bound via `NDV(x)`. When that upper bound saturates the HLL error band, fall back to
      // checking bare attributes alone so a provably unique bare key still rejects while a
      // transform over a unique key is treated as unknown (`None`).
      val hasTransformedAttr = nodeGroupExps.exists(e =>
        !e.isInstanceOf[Attribute] && !e.references.subsetOf(bareAttrs))
      if (hasTransformedAttr && r >= 1.0 - conf.ndvMaxError) {
        if (bareAttrs.nonEmpty) {
          estimateGroupReductionRatio(bareAttrs.toSeq, plan).filter(_ >= 1.0 - conf.ndvMaxError)
        } else {
          None
        }
      } else {
        Some(r)
      }
    }
  }

  private def effectiveGroupingExps(
      joinKeys: Seq[Expression],
      planGroup: Seq[Attribute],
      ctx: AggContext): ExpressionSet = {
    val availableAttrs = AttributeSet(planGroup ++ joinKeys.collect { case a: Attribute => a })
    val unwrappedGroup = planGroup.map(g => ctx.aliasNodes.get(g).map(_.child).getOrElse(g))
    val keptJoinKeys = joinKeys.filterNot {
      case _: Attribute => false
      case o => canKeepJoinKeyOnJoin(o, availableAttrs)
    }
    ExpressionSet(keptJoinKeys ++ unwrappedGroup)
  }

  private def canKeepJoinKeyOnJoin(key: Expression, availableAttrs: AttributeSet): Boolean =
    key.references.nonEmpty &&
      key.references.subsetOf(availableAttrs) &&
      (key.references.forall(a => hasExactKeyRepresentation(a.dataType)) ||
        (key.isInstanceOf[KnownFloatingPointNormalized] && key.references.size == 1 &&
          key.semanticEquals(NormalizeFloatingNumbers.normalize(key.references.head))))

  private def pullOutJoinKeys(
      name: String,
      joinKeys: Seq[Expression],
      neededAliases: Seq[Alias],
      groupingExps: Seq[Attribute]): (Map[Expression, Expression], Seq[NamedExpression]) = {
    val groupSet = AttributeSet(groupingExps)
    val availableAttrs = groupSet ++ AttributeSet(joinKeys.collect { case a: Attribute => a })
    val groupingAliases = neededAliases.filter(a => groupSet.contains(a.toAttribute))
    val complexMap = mutable.LinkedHashMap.empty[Expression, NamedExpression]
    val rewrites = mutable.HashMap.empty[Expression, Expression]
    joinKeys.foreach {
      case _: Attribute =>
      case o =>
        val keepOnJoin = canKeepJoinKeyOnJoin(o, availableAttrs)
        val rewrittenOpt = groupingAliases
          .find(a => a.child.semanticEquals(o) && a.dataType == o.dataType)
          .map(_.toAttribute)
          .orElse(Option.when(!keepOnJoin) {
            complexMap.getOrElseUpdate(o.canonicalized, Alias(o, s"_pullout_$name")()).toAttribute
          })
        rewrittenOpt.foreach(rewrites.put(o.canonicalized, _))
    }
    (rewrites.toMap, complexMap.values.toSeq)
  }

  private def rewriteFinalAggregate(
      agg: Aggregate,
      distinctAggs: Seq[AggregateExpression],
      res: PushResult,
      missingTopAliases: Seq[Alias]): Aggregate = {
    val rewrittenByKey = distinctAggs.map { ae =>
      val key = ae.canonicalized
      val fn = ae.aggregateFunction.asInstanceOf[SplittableAggregate]
      val ownerOpt = res.pushedBuffers.get(key)
      val otherMults = res.mults.collect { case (id, a) if !ownerOpt.exists(_._1 == id) => a }
      key -> ae.copy(
        aggregateFunction = fn.mergeScaled(ownerOpt.map(_._2), otherMults),
        mode = Complete)
    }.toMap

    val newAggExprs = agg.aggregateExpressions.map { expr =>
      expr.transformDown {
        case ae: AggregateExpression => rewrittenByKey(ae.canonicalized)
      }.asInstanceOf[NamedExpression]
    }
    val aggRefs = AttributeSet(agg.groupingExpressions ++ newAggExprs)
    val neededAliases = missingTopAliases.filter(a => aggRefs.contains(a.toAttribute))
    val mergeProj = (res.plan.output.filter(aggRefs.contains) ++ neededAliases).distinctBy(_.exprId)
    agg.copy(aggregateExpressions = newAggExprs, child = collapseTopProject(mergeProj, res.plan))
  }

  // ===============================================================================================
  // Set-context (duplicate-agnostic) recursive partial deduplication
  // ===============================================================================================

  private def isSetJoinType(jt: JoinType): Boolean = jt match {
    case Inner | LeftOuter | RightOuter | FullOuter | Cross => true
    case _ => false
  }

  private def tryDeduplicateDistinctJoin(
      agg: Aggregate,
      aggExps: Seq[NamedExpression],
      projectListOpt: Option[Seq[NamedExpression]],
      j: Join,
      dppProtected: Set[LogicalPlan]): Option[LogicalPlan] = {
    if (isShuffleOrExpandingJoin(j) &&
        isSetJoinType(j.joinType) &&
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
            isShuffleOrExpandingJoin(j) &&
            isSetJoinType(j.joinType) =>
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
    combineWithBroadcastRollback(join, newLeft, newRight) { (l, r) =>
      val newJoin = join.copy(left = l.getOrElse(join.left), right = r.getOrElse(join.right))
      Option.when(preservesBroadcastPlan(join, newJoin, dppProtected))(newJoin)
    }
  }

  private def tryPartialDeduplicate(plan: LogicalPlan): Option[PartialAggregate] = {
    if (isAlreadyReduced(plan, ExpressionSet(plan.output))) {
      return None
    }
    val output = plan.output.distinctBy(_.exprId)
    val safeToDeduplicate = output.nonEmpty && output.forall { a =>
      hasExactKeyRepresentation(a.dataType) && RowOrdering.isOrderable(a.dataType)
    }
    if (safeToDeduplicate && meetsBenefitRatio(estimateGroupReductionRatio(output, plan))) {
      Some(PartialAggregate(output, Nil, Nil, plan))
    } else {
      None
    }
  }

  // ===============================================================================================
  // Shared guards, broadcast/DPP protection, and subquery-aware traversal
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
      resL: Option[T],
      resR: Option[T])(
      combine: (Option[T], Option[T]) => Option[R]): Option[R] = {
    if (resL.isEmpty && resR.isEmpty) {
      return None
    }
    combine(resL, resR).orElse {
      if (resL.isDefined && resR.isDefined) {
        getBroadcastHashJoinBuildSide(join, conf) match {
          case Some(BuildLeft) => combine(None, resR)
          case Some(BuildRight) => combine(resL, None)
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

  /**
   * Whether `expr` can be evaluated safely on every row of a pushed join side before the join
   * filters rows out. Combines [[ExprUtils.isTotalOperator]] with rule-local non-throwing checks
   * in a single O(N) pass without touching shared [[Expression.isTotal]].
   */
  private def canPushUnconditionally(expr: Expression): Boolean = {
    def isSafe(e: Expression): Boolean = e match {
      case _: AttributeReference | _: Literal | _: ResolvedCollation => true
      case _ if ExprUtils.isTotalOperator(e) || isRuleLocalNoThrow(e) =>
        e.children.forall(isSafe)
      case _ => false
    }
    expr.deterministic && !expr.containsPattern(PLAN_EXPRESSION) && isSafe(expr)
  }

  private def isRuleLocalNoThrow(expr: Expression): Boolean = expr match {
    case _: If | _: CaseWhen | _: Upper | _: Lower => true
    case UnscaledValue(child) => child.dataType match {
      case DecimalType.Fixed(p, s) => s >= 0 && p <= Decimal.MAX_LONG_DIGITS
      case _ => false
    }
    case Divide(l, Literal(d: Double, DoubleType), _) if l.dataType == DoubleType => d != 0.0
    case b: BinaryArithmetic => (b.left.dataType, b.right.dataType, b.dataType) match {
      case (DecimalType.Fixed(p1, s1), DecimalType.Fixed(p2, s2), DecimalType.Fixed(outP, outS))
          if s1 >= 0 && s2 >= 0 && outS >= 0 =>
        val (i1, i2, outInt) = (p1 - s1, p2 - s2, outP - outS)
        b match {
          case _: Add | _: Subtract => outInt >= math.max(i1, i2) + 1
          case _: Multiply => outInt >= i1 + i2 + (if (outS < s1 + s2) 1 else 0)
          case Divide(_, Literal(d: Decimal, _), _) if !d.isZero =>
            val divScale = if (d.abs >= Decimal.ONE) 0 else s2
            outInt >= i1 + divScale + (if (outS < s1 - divScale) 1 else 0)
          case _ => false
        }
      case _ => false
    }
    case _ => false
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

  private def meetsBenefitRatio(
      ratioOpt: Option[Double],
      allowMissingStats: => Boolean = false): Boolean = {
    val threshold = conf.partialAggregationOptimizationBenefitRatio
    ratioOpt match {
      // Never push when CBO proves (near-)zero reduction. The HyperLogLog++ distinct-count
      // estimate backing this ratio carries up to `conf.ndvMaxError` relative standard
      // deviation, so a truly unique key (true ratio == 1.0, e.g. a primary key Spark has no
      // declared uniqueness constraint for) can surface as a ratio just under 1.0 instead of
      // exactly 1.0. Treat anything within that error band as unreduced too, even when
      // `threshold == 1.0`. When stats are unavailable (`None`), push only when
      // `allowMissingStats` holds (the subtree owns at least one column aggregate and introduces
      // no grouping expressions beyond the root `Aggregate`'s `Inner`-join key equivalence class).
      case Some(ratio) => ratio < 1.0 - conf.ndvMaxError && ratio <= threshold
      case None => allowMissingStats
    }
  }

  private def hasExactKeyRepresentation(dataType: DataType): Boolean =
    UnsafeRowUtils.isBinaryStable(dataType) &&
      !NormalizeFloatingNumbers.needNormalize(dataType) &&
      !dataType.existsRecursively(_.isInstanceOf[UserDefinedType[_]])

  private def isAlreadyReduced(plan: LogicalPlan, groupingExps: ExpressionSet): Boolean =
    plan match {
      case _: Aggregate | _: PartialAggregate | Project(_, _: PartialAggregate) => true
      case _ => plan.distinctKeys.exists(_.subsetOf(groupingExps))
    }

  private def isShuffleOrExpandingJoin(join: Join): Boolean =
    !canPlanAsBroadcastHashJoin(join, conf) ||
      join.stats.rowCount.exists { joinCnt =>
        join.children.flatMap(_.stats.rowCount).maxOption.exists(maxCnt => joinCnt > maxCnt * 2)
      }

  private def containsShuffleOrExpandingJoin(plan: LogicalPlan): Boolean = plan match {
    case j: Join if isShuffleOrExpandingJoin(j) => true
    case j: Join =>
      val (sideLeft, sideRight) = splittableSides(j.joinType)
      val (probeLeft, probeRight) = getBroadcastHashJoinBuildSide(j, conf) match {
        case Some(BuildLeft) => (false, true)
        case Some(BuildRight) => (true, false)
        case None => (true, true)
      }
      (sideLeft && probeLeft && containsShuffleOrExpandingJoin(j.left)) ||
        (sideRight && probeRight && containsShuffleOrExpandingJoin(j.right))
    case Project(projList, child) if projList.forall(_.isInstanceOf[Attribute]) =>
      containsShuffleOrExpandingJoin(child)
    case _ => false
  }

  private def preservesBroadcastPlan(
      oldJoin: Join,
      newJoin: Join,
      dppProtected: Set[LogicalPlan]): Boolean = {
    (getBroadcastHashJoinBuildSide(oldJoin, conf),
      getBroadcastHashJoinBuildSide(newJoin, conf)) match {
      case (Some(_), None) => false
      case (None, Some(BuildLeft)) => !isDppProtected(oldJoin.right, dppProtected)
      case (None, Some(BuildRight)) => !isDppProtected(oldJoin.left, dppProtected)
      case (Some(oldSide), Some(newSide)) if oldSide != newSide =>
        val oldBuild = if (oldSide == BuildLeft) oldJoin.left else oldJoin.right
        !isDppProtected(oldBuild, dppProtected)
      case _ => true
    }
  }

  private def isDppProtected(side: LogicalPlan, dppProtected: Set[LogicalPlan]): Boolean =
    dppProtected.nonEmpty && dppProtected.contains(withoutDppFilters(side).canonicalized)

  /**
   * Protects every plan (and its subtree/subqueries) referenced by a [[DynamicPruningSubquery]]
   * in `plan` so static and AQE dynamic broadcast reuse never lose their DPP build plan.
   */
  private def dppProtectedPlans(plan: LogicalPlan): Set[LogicalPlan] = {
    if (!conf.exchangeReuseEnabled || !plan.containsPattern(DYNAMIC_PRUNING_SUBQUERY)) {
      return Set.empty
    }
    val result = mutable.HashSet.empty[LogicalPlan]
    def protectTree(p: LogicalPlan): Unit = {
      if (result.add(withoutDppFilters(p).canonicalized)) {
        forEachNonDppSubquery(p)(protectTree)
        p.children.foreach(protectTree)
      }
    }
    forEachNodeSkippingDpp(plan) {
      case Filter(cond, _) if cond.containsPattern(DYNAMIC_PRUNING_SUBQUERY) =>
        splitConjunctivePredicates(cond).foreach {
          case dpp: DynamicPruningSubquery => dpp.reusablePlans.foreach(protectTree)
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

  private def transformUpSkippingDppBuildPlans(
      plan: LogicalPlan,
      cond: TreePatternBits => Boolean)(
      f: PartialFunction[LogicalPlan, LogicalPlan]): LogicalPlan = {
    plan.transformUpWithPruning(cond) {
      case p =>
        val withRewrittenSubqueries = p.transformExpressionsDownWithPruning(t =>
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
