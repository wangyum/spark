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
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.JoinEstimation
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern._
import org.apache.spark.sql.catalyst.trees.TreePatternBits
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, Decimal, DecimalType, DoubleType, UserDefinedType}

/**
 * Single-pass N-way map-side [[PartialAggregate]] pushdown through join trees, organized around
 * four orthogonal components:
 *  - [[SafetyGuard]]: protects `DynamicPruningSubquery` build plans and enforces broadcast-plan
 *    preservation (with automatic build-side rollback) on every rewritten `Join`.
 *  - [[PushPolicy]]: centralizes the Shuffle-Boundary Principle, reducibility checks, and CBO
 *    benefit-ratio / 1-level speculative gating shared across both pushdown paths.
 *  - [[EquiJoinPushdown]]: algebraic N-way pushdown beneath [[Aggregate]]s whose functions
 *    implement [[SplittableAggregate]] (and key-pruned `Inner` `DISTINCT`), using the Locality
 *    Theorem of Multiplicity and [[MergeBuffer]] for post-join merging.
 *  - [[SetDeduplication]]: recursive group-only deduplication beneath non-broadcast
 *    `LeftSemi`/`LeftAnti` right subtrees and duplicate-agnostic `DISTINCT` joins.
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

    val guard = SafetyGuard(plan, conf)
    val policy = new PushPolicy(conf)
    guard.traverse(plan, targetPattern) {
      case j @ Join(_, right, LeftSemiOrAnti(_), cond, _)
          if !j.isStreaming &&
            cond.forall(_.deterministic) &&
            !canPlanAsBroadcastHashJoin(j, conf) =>
        SetDeduplication.deduplicate(right, isTopLevel = true, guard, policy)
          .map(r => j.copy(right = r)).getOrElse(j)

      case agg @ Aggregate(_, _, JoinWithOptionalProject(projOpt, j), _)
          if isEligibleAggRoot(agg, projOpt, j, policy) =>
        // EquiJoinPushdown handles Multiset equi-joins and key-pruned Inner DISTINCT (supporting
        // float, non-binary collation, and complex key pullout). SetDeduplication catches
        // non-equi, cross-side GROUP BY, outer/cross DISTINCT, and all-DISTINCT aggregates.
        EquiJoinPushdown.push(agg, j, projOpt, guard, policy)
          .orElse(SetDeduplication.deduplicateDistinctJoin(agg, projOpt, j, guard, policy))
          .getOrElse(agg)
    }
  }

  private def isEligibleAggRoot(
      agg: Aggregate,
      projOpt: Option[Seq[NamedExpression]],
      j: Join,
      policy: PushPolicy): Boolean = {
    !agg.isStreaming &&
      !hasDirectPartialAggregate(j) &&
      policy.hasDeeperShuffle(j) &&
      j.condition.forall(_.deterministic) &&
      agg.groupingExpressions.forall(_.deterministic) &&
      agg.aggregateExpressions.forall(_.deterministic) &&
      projOpt.forall(_.forall(_.deterministic))
  }

  // ===============================================================================================
  // 1. SafetyGuard: broadcast preservation & DPP build-plan protection
  // ===============================================================================================

  private object SafetyGuard {
    def apply(plan: LogicalPlan, conf: SQLConf): SafetyGuard = {
      val protectedPlans = if (!conf.exchangeReuseEnabled ||
          !plan.containsPattern(DYNAMIC_PRUNING_SUBQUERY)) {
        Set.empty[LogicalPlan]
      } else {
        // Protect every plan (and its subtree/subqueries) referenced by a DynamicPruningSubquery
        // so static and AQE dynamic broadcast reuse never lose their DPP build plan.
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
              case dpp: DynamicPruningSubquery => dpp.reusablePlans.foreach(protect)
              case _ =>
            }
          case _ =>
        }
        result.toSet
      }
      new SafetyGuard(protectedPlans, conf)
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
  }

  private final class SafetyGuard(protectedPlans: Set[LogicalPlan], conf: SQLConf) {

    def isProtected(side: LogicalPlan): Boolean =
      protectedPlans.nonEmpty &&
        protectedPlans.contains(SafetyGuard.withoutDppFilters(side).canonicalized)

    /** Bottom-up traversal across the main plan and non-DPP subqueries (never mutating DPP). */
    def traverse(
        plan: LogicalPlan,
        cond: TreePatternBits => Boolean)(
        f: PartialFunction[LogicalPlan, LogicalPlan]): LogicalPlan = {
      plan.transformUpWithPruning(cond) {
        case p =>
          val withRewrittenSubqueries = p.transformExpressionsDownWithPruning(t =>
              t.containsPattern(PLAN_EXPRESSION) && cond(t)) {
            case dpp: DynamicPruningSubquery => dpp
            case e: PlanExpression[LogicalPlan @unchecked] =>
              val newSubPlan = traverse(e.plan, cond)(f)
              if (newSubPlan ne e.plan) e.withNewPlan(newSubPlan) else e
          }
          f.applyOrElse(withRewrittenSubqueries, identity[LogicalPlan])
      }
    }

    /**
     * Rebuilds `join` from pushed child results while guaranteeing broadcast-plan and DPP
     * preservation. If pushing both sides violates preservation on a broadcast join, retries
     * by rolling back only the build side.
     */
    def safeRebuildJoin[T, R](
        join: Join,
        resL: Option[T],
        resR: Option[T])(
        build: (Option[T], Option[T]) => (Join, R)): Option[R] = {
      if (resL.isEmpty && resR.isEmpty) {
        return None
      }
      def attempt(l: Option[T], r: Option[T]): Option[R] = {
        val (newJoin, result) = build(l, r)
        Option.when(preservesBroadcast(join, newJoin))(result)
      }
      attempt(resL, resR).orElse {
        if (resL.isDefined && resR.isDefined) {
          getBroadcastHashJoinBuildSide(join, conf) match {
            case Some(BuildLeft) => attempt(None, resR)
            case Some(BuildRight) => attempt(resL, None)
            case None => None
          }
        } else {
          None
        }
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
  // 2. PushPolicy: Shuffle-Boundary Principle, reducibility, and CBO benefit-ratio gating
  // ===============================================================================================

  private final class PushPolicy(conf: SQLConf) {

    private val RecursiveBenefitRatioCap = 0.5

    def allowsUnaggregatedSpeculativePush: Boolean =
      conf.partialAggregationOptimizationBenefitRatio == 1.0

    def isExpandingJoin(join: Join): Boolean =
      !JoinEstimation.isCartesianFallback(join) &&
        join.stats.rowCount.exists { joinCnt =>
          join.children.flatMap(_.stats.rowCount).maxOption.exists(maxCnt => joinCnt > maxCnt * 2)
        }

    def isShuffleBoundary(join: Join): Boolean =
      !canPlanAsBroadcastHashJoin(join, conf) || isExpandingJoin(join)

    /**
     * Whether `plan` already produces output hash-partitioned on a subset of `parentSideKeys` from
     * an underlying shuffle equi-join (possibly through attribute-only Projects, Filters, and
     * non-expanding BHJ probe sides). For a non-expanding parent shuffle join, `EnsureRequirements`
     * will not insert an `Exchange` above `plan`, so blindly inserting a `PartialAggregate` at
     * `ratio == 1.0` saves zero shuffle and can break the child's `SortOrder`.
     */
    def isCoPartitionedShuffleChild(
        plan: LogicalPlan,
        parentSideKeys: Seq[Expression]): Boolean = {
      val parentKeySet = ExpressionSet(parentSideKeys)
      def check(p: LogicalPlan): Boolean = p match {
        case Project(projList, child) if projList.forall(_.isInstanceOf[Attribute]) =>
          check(child)
        case Filter(_, child) =>
          check(child)
        case j @ ExtractEquiJoinKeys(jt, lKeys, rKeys, _, _, _, _, _)
            if !canPlanAsBroadcastHashJoin(j, conf) =>
          val lMatch = lKeys.nonEmpty && ExpressionSet(lKeys).subsetOf(parentKeySet)
          val rMatch = rKeys.nonEmpty && ExpressionSet(rKeys).subsetOf(parentKeySet)
          jt match {
            case Inner => lMatch || rMatch
            case LeftOuter | LeftSemi | LeftAnti => lMatch
            case RightOuter => rMatch
            case _ => false
          }
        case j: Join =>
          getBroadcastHashJoinBuildSide(j, conf) match {
            case Some(BuildRight) => check(j.left)
            case Some(BuildLeft) => check(j.right)
            case None => false
          }
        case _ => false
      }
      parentKeySet.nonEmpty && check(plan)
    }

    def hasDeeperShuffle(plan: LogicalPlan): Boolean = plan match {
      case j: Join if isShuffleBoundary(j) => true
      case j: Join =>
        val (probeLeft, probeRight) = splittableProbeSides(j)
        (probeLeft && hasDeeperShuffle(j.left)) || (probeRight && hasDeeperShuffle(j.right))
      case Project(projList, child) if projList.forall(_.isInstanceOf[Attribute]) =>
        hasDeeperShuffle(child)
      case _ => false
    }

    /**
     * Shuffle-Boundary Principle: on a shuffle or >2x expanding join, allow all splittable sides;
     * on a non-expanding BHJ, never descend into its build side and only descend into its probe
     * side if a deeper shuffle or expanding join lies beneath it.
     */
    def allowedSides(join: Join, isBoundary: Boolean): (Boolean, Boolean) = {
      if (isBoundary) {
        splittableSides(join.joinType)
      } else {
        val (probeLeft, probeRight) = splittableProbeSides(join)
        (probeLeft && hasDeeperShuffle(join.left), probeRight && hasDeeperShuffle(join.right))
      }
    }

    /**
     * Unified profitability gate shared by both EquiJoinPushdown and SetDeduplication across the
     * four `(cboOn / cboOff) x (ratio < 1.0 / ratio == 1.0)` regimes:
     *  - `cboOff` (or unanalyzed plan with no `rowCount`): never recurse; cap strictly at one
     *    shuffle level (`isTopShuffleLevel && allowSpeculative`).
     *  - `cboOn` + `ratio < 1.0`: require CBO to prove `upperOpt <= threshold && < uniqueBand`
     *    (no speculative push on partial stats or Cartesian-fallback joins), with N-way recursion.
     *  - `cboOn` + `ratio == 1.0`: unconditionally push at the first real shuffle/expanding
     *    boundary (`isTopShuffleLevel && hasShuffleBoundaryAbove`); deeper recursion (or a
     *    co-partitioned non-expanding child with no `Exchange` above it) requires CBO to prove
     *    reduction `<= 0.5 && < uniqueBand`.
     */
    def shouldPush(
        plan: LogicalPlan,
        groupingExps: ExpressionSet,
        isTopShuffleLevel: Boolean,
        allowSpeculative: Boolean,
        hasShuffleBoundaryAbove: Boolean = true): Boolean = {
      if (isAlreadyReduced(plan, groupingExps)) {
        return false
      }
      val threshold = conf.partialAggregationOptimizationBenefitRatio
      val uniqueBand = 1.0 - conf.ndvMaxError
      val hasCboStats = conf.cboEnabled && plan.stats.rowCount.isDefined
      if (!hasCboStats) {
        isTopShuffleLevel && allowSpeculative
      } else if (threshold == 1.0 && isTopShuffleLevel && hasShuffleBoundaryAbove) {
        true
      } else {
        val cap = if (threshold == 1.0) RecursiveBenefitRatioCap else threshold
        val (lowerOpt, upperOpt) = estimateGroupReductionRatio(groupingExps.toSeq, plan)
        !lowerOpt.exists(l => l > cap || l >= uniqueBand) &&
          upperOpt.exists(u => u <= cap && u < uniqueBand)
      }
    }

    private def splittableSides(jt: JoinType): (Boolean, Boolean) = jt match {
      case Inner => (true, true)
      case LeftOuter | LeftSemi | LeftAnti => (true, false)
      case RightOuter => (false, true)
      case _ => (false, false)
    }

    private def splittableProbeSides(j: Join): (Boolean, Boolean) = {
      val (sideLeft, sideRight) = splittableSides(j.joinType)
      getBroadcastHashJoinBuildSide(j, conf) match {
        case Some(BuildLeft) => (false, sideRight)
        case Some(BuildRight) => (sideLeft, false)
        case None => (sideLeft, sideRight)
      }
    }

    private def isAlreadyReduced(plan: LogicalPlan, groupingExps: ExpressionSet): Boolean =
      plan match {
        case _: Aggregate | _: PartialAggregate | Project(_, _: PartialAggregate) => true
        case _ =>
          plan.stats.rowCount.exists(_ <= 1) ||
            plan.distinctKeys.exists(_.subsetOf(groupingExps))
      }
  }

  // ===============================================================================================
  // 3. EquiJoinPushdown: N-way algebraic pushdown with Locality Theorem & MergeBuffer
  // ===============================================================================================

  private object EquiJoinPushdown {

    private case class PushedBuffer(attrs: Seq[Attribute], ownMult: Option[Attribute])

    private case class PushResult(
        plan: LogicalPlan,
        keyRewrites: Map[Expression, Expression] = Map.empty,
        pushedBuffers: Map[Expression, PushedBuffer] = Map.empty,
        mults: Seq[Attribute] = Nil)

    private case class JoinKeyPlan(
        groupingAttrs: Seq[Attribute],
        cboGroupingExps: ExpressionSet,
        keyRewrites: Map[Expression, Expression],
        pulledAliases: Seq[Alias])

    def push(
        agg: Aggregate,
        topJoin: Join,
        topProjOpt: Option[Seq[NamedExpression]],
        guard: SafetyGuard,
        policy: PushPolicy): Option[LogicalPlan] = {
      if (!agg.groupingExpressions.forall(_.isInstanceOf[Attribute])) {
        return None
      }
      val distinctAggs = agg.aggregateExpressions
        .flatMap(_.collect { case ae: AggregateExpression => ae })
        .distinctBy(_.canonicalized)
      // Non-Inner distinct-only joins (e.g. LeftOuter/FullOuter/Cross with no aggregates) defer to
      // `SetDeduplication` so both sides can be deduplicated.
      if (distinctAggs.exists(SplittableAggregate.unapply(_).isEmpty) ||
          (distinctAggs.isEmpty && topJoin.joinType != Inner)) {
        return None
      }
      new Session(agg, topJoin, topProjOpt, distinctAggs, guard, policy).run()
    }

    private def extractEquiJoinKeys(
        join: Join): Option[(Seq[Expression], Seq[Expression])] = join match {
      case ExtractEquiJoinKeys(
          Inner | LeftOuter | RightOuter | LeftSemi | LeftAnti,
          leftKeys, rightKeys, None, _, _, _, _)
          if !join.isStreaming &&
            join.condition.forall(_.deterministic) &&
            !join.condition.exists(_.containsPattern(PLAN_EXPRESSION)) &&
            ExtractEquiJoinKeys.nullSafeKeysWithNullDefault(leftKeys).isEmpty =>
        Some((leftKeys, rightKeys))
      case _ => None
    }

    private def canKeepJoinKeyOnJoin(key: Expression, availableAttrs: AttributeSet): Boolean =
      key.references.nonEmpty &&
        key.references.subsetOf(availableAttrs) &&
        (key.references.forall(a => hasExactKeyRepresentation(a.dataType)) ||
          (key.isInstanceOf[KnownFloatingPointNormalized] && key.references.size == 1 &&
            key.semanticEquals(NormalizeFloatingNumbers.normalize(key.references.head))))

    private final class Session(
        agg: Aggregate,
        topJoin: Join,
        topProjOpt: Option[Seq[NamedExpression]],
        distinctAggs: Seq[AggregateExpression],
        guard: SafetyGuard,
        policy: PushPolicy) {

      // --- Step 1: Root query demands ---

      private val isDistinctOnly: Boolean = distinctAggs.isEmpty
      private val topProjList: Seq[NamedExpression] =
        topProjOpt.getOrElse(topJoin.output).distinctBy(_.exprId)
      private val aliasNodes: AttributeMap[Alias] = getAliasMap(topProjList)
      private val totalMultAggKeys: Set[Expression] = distinctAggs.collect {
        case ae if ae.aggregateFunction.asInstanceOf[SplittableAggregate].needsMultiplicity =>
          ae.canonicalized
      }.toSet

      private val groupAttrs: Seq[Attribute] =
        agg.groupingExpressions.map(_.asInstanceOf[Attribute]).distinctBy(_.exprId)
      private val refGroups: Seq[(Attribute, AttributeSet)] =
        groupAttrs.map(g => g -> replaceAlias(g, aliasNodes).references).filter(_._2.nonEmpty)
      private val refAggs: Seq[(AggregateExpression, AttributeSet)] =
        distinctAggs.map(ae => ae -> replaceAlias(ae, aliasNodes).references).filter(_._2.nonEmpty)

      private def canSplitAt(j: Join, parentKeys: Seq[Expression]): Boolean = {
        val jOut = j.outputSet
        val lOut = j.left.outputSet
        val rOut = j.right.outputSet
        def fitsOneSide(refs: AttributeSet): Boolean = refs.subsetOf(lOut) || refs.subsetOf(rOut)
        parentKeys.forall(k => fitsOneSide(k.references)) &&
          refGroups.forall { case (_, refs) => !refs.subsetOf(jOut) || fitsOneSide(refs) } &&
          refAggs.forall { case (_, refs) => !refs.subsetOf(jOut) || fitsOneSide(refs) }
      }

      def run(): Option[LogicalPlan] =
        pushIntoJoin(topJoin, Nil, shuffleDepth = 0).map(rewriteFinalAggregate)

      // --- Step 2: Join-tree descent ---

      private def pushSubtree(
          plan: LogicalPlan,
          parentKeys: Seq[Expression],
          shuffleDepth: Int,
          canStopHere: Boolean,
          hasShuffleBoundaryAbove: Boolean): Option[PushResult] = {
        if (guard.isProtected(plan)) {
          None
        } else {
          pushIntoJoin(plan, parentKeys, shuffleDepth)
            .orElse(Option.when(canStopHere)(
              tryPushNode(
                plan,
                parentKeys,
                isTopShuffleLevel = shuffleDepth == 1,
                hasShuffleBoundaryAbove = hasShuffleBoundaryAbove)).flatten)
        }
      }

      private def pushIntoJoin(
          plan: LogicalPlan,
          parentKeys: Seq[Expression],
          shuffleDepth: Int): Option[PushResult] = {
        val (innerProjOpt, j) = plan match {
          case JoinWithOptionalProject(projOpt, join)
              if projOpt.forall(_.forall(_.isInstanceOf[Attribute])) =>
            (projOpt, join)
          case _ => return None
        }
        val (lKeys, rKeys) = extractEquiJoinKeys(j).getOrElse(return None)
        if (!canSplitAt(j, parentKeys)) {
          return None
        }
        val isBoundary = policy.isShuffleBoundary(j)
        val (allowLeft, allowRight) = policy.allowedSides(j, isBoundary)
        if (!allowLeft && !allowRight) {
          return None
        }
        // Increment only on shuffle/expanding boundaries so pipelined non-expanding BHJs above the
        // first shuffle join (e.g. star-schema dimension broadcasts like TPC-DS Q24a without stats)
        // still allow 1-level speculative pushdown at that first shuffle boundary.
        val nextDepth = if (isBoundary) shuffleDepth + 1 else shuffleDepth
        val isExpanding = policy.isExpandingJoin(j)
        val (lParentKeys, rParentKeys) =
          parentKeys.partition(_.references.subsetOf(j.left.outputSet))
        val resL = Option.when(allowLeft) {
          val hasBoundaryL =
            isBoundary && (isExpanding || !policy.isCoPartitionedShuffleChild(j.left, lKeys))
          pushSubtree(j.left, lParentKeys ++ lKeys, nextDepth, isBoundary, hasBoundaryL)
        }.flatten
        val resR = Option.when(allowRight) {
          val hasBoundaryR =
            isBoundary && (isExpanding || !policy.isCoPartitionedShuffleChild(j.right, rKeys))
          pushSubtree(j.right, rParentKeys ++ rKeys, nextDepth, isBoundary, hasBoundaryR)
        }.flatten
        val wrapperAttrs = innerProjOpt.map(_.map(_.asInstanceOf[Attribute]))
        rebuildJoin(j, wrapperAttrs, lKeys, rKeys, resL, resR)
      }

      private def rebuildJoin(
          j: Join,
          wrapperAttrs: Option[Seq[Attribute]],
          lKeys: Seq[Expression],
          rKeys: Seq[Expression],
          resL: Option[PushResult],
          resR: Option[PushResult]): Option[PushResult] = {
        guard.safeRebuildJoin(j, resL, resR) { (optL, optR) =>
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
          val outPlan = wrapperAttrs match {
            case Some(origAttrs) =>
              val extra = newJoin.output.filterNot(j.outputSet.contains)
              val kept =
                (origAttrs.filter(newJoin.outputSet.contains) ++ extra).distinctBy(_.exprId)
              if (kept == newJoin.output) newJoin else Project(kept, newJoin)
            case None => newJoin
          }
          (newJoin, PushResult(
            plan = outPlan,
            keyRewrites = rL.keyRewrites ++ rR.keyRewrites,
            pushedBuffers = rL.pushedBuffers ++ rR.pushedBuffers,
            mults = rL.mults ++ rR.mults))
        }
      }

      // --- Step 3: Node materialization ---

      private def tryPushNode(
          plan: LogicalPlan,
          joinKeys: Seq[Expression],
          isTopShuffleLevel: Boolean,
          hasShuffleBoundaryAbove: Boolean): Option[PushResult] = {
        val out = plan.outputSet
        val planGroup = refGroups.collect { case (g, refs) if refs.subsetOf(out) => g }
        val planAggs = refAggs.collect { case (ae, refs) if refs.subsetOf(out) => ae }
        val hasOtherSideAggs = refAggs.exists { case (_, refs) => !refs.subsetOf(out) }
        val neededSet = AttributeSet(planGroup ++ planAggs)
        val neededAliases = topProjList.collect {
          case a: Alias if neededSet.contains(a.toAttribute) => a
        }
        if (!joinKeys.forall(canPushUnconditionally) ||
            !neededAliases.forall(a => canPushUnconditionally(a.child)) ||
            !planAggs.forall(_.aggregateFunction.children.forall(canPushUnconditionally))) {
          return None
        }
        val keyPlan = resolveJoinKeys(joinKeys, planGroup, neededAliases)
        val partialFns = planAggs.map { ae =>
          ae -> ae.aggregateFunction.asInstanceOf[SplittableAggregate].partialAggregateFunction
        }
        val bufAttrs = partialFns.flatMap { case (_, fn) => fn.aggBufferAttributes }
        // Without CBO stats at `ratio < 1.0`, push a Multiset side only when it owns ALL
        // column-referencing aggregates (`planAggs.nonEmpty && !hasOtherSideAggs`) so at most one
        // side is pushed and no cross-side `partial_count(1)` (`mult`) widens the shuffle (e.g.
        // TPC-DS Q64/Q49). Pure `DISTINCT` (`isDistinctOnly`) adds zero buffer columns, and
        // `ratio == 1.0` pushes both sides one shuffle level.
        val allowSpeculative =
          (planAggs.nonEmpty && !hasOtherSideAggs) ||
            isDistinctOnly ||
            policy.allowsUnaggregatedSpeculativePush
        if (!Aggregate.supportsHashAggregate(bufAttrs, keyPlan.groupingAttrs) ||
            !policy.shouldPush(
              plan,
              keyPlan.cboGroupingExps,
              isTopShuffleLevel,
              allowSpeculative,
              hasShuffleBoundaryAbove)) {
          return None
        }
        Some(buildPartialAggregate(plan, keyPlan, partialFns, neededAliases))
      }

      private def resolveJoinKeys(
          joinKeys: Seq[Expression],
          planGroup: Seq[Attribute],
          neededAliases: Seq[Alias]): JoinKeyPlan = {
        val groupSet = AttributeSet(planGroup)
        val availableAttrs = groupSet ++ AttributeSet(joinKeys.collect { case a: Attribute => a })
        val groupingAliases = neededAliases.filter(a => groupSet.contains(a.toAttribute))
        val pulled = mutable.LinkedHashMap.empty[Expression, Alias]
        val rewrites = mutable.HashMap.empty[Expression, Expression]
        val keyAttrs = mutable.ArrayBuffer.empty[Attribute]
        val cboKeys = mutable.ArrayBuffer.empty[Expression]

        joinKeys.foreach {
          case a: Attribute =>
            keyAttrs += a
            cboKeys += a
          case expr =>
            // Tier 1: reuse an identical grouping alias already emitted by this node.
            val matched = groupingAliases.find { a =>
              a.child.semanticEquals(expr) && a.dataType == expr.dataType
            }
            matched match {
              case Some(alias) =>
                rewrites.put(expr.canonicalized, alias.toAttribute)
              case None if canKeepJoinKeyOnJoin(expr, availableAttrs) =>
                // Tier 2: join can evaluate `expr` directly from attributes already grouped on.
              case None =>
                // Tier 3: evaluate `expr` once below PartialAggregate and rewrite join.
                val alias = pulled.getOrElseUpdate(expr.canonicalized, Alias(expr, "_pullout")())
                rewrites.put(expr.canonicalized, alias.toAttribute)
                keyAttrs += alias.toAttribute
                cboKeys += expr
            }
        }
        val unwrappedGroup = planGroup.map(g => aliasNodes.get(g).map(_.child).getOrElse(g))
        JoinKeyPlan(
          groupingAttrs = (keyAttrs ++ planGroup).distinctBy(_.exprId).toSeq,
          cboGroupingExps = ExpressionSet(cboKeys.toSeq ++ unwrappedGroup),
          keyRewrites = rewrites.toMap,
          pulledAliases = pulled.values.toSeq)
      }

      private def buildPartialAggregate(
          plan: LogicalPlan,
          keyPlan: JoinKeyPlan,
          partialFns: Seq[(AggregateExpression, DeclarativeAggregate)],
          neededAliases: Seq[Alias]): PushResult = {
        case class PartialEntry(
            key: Expression,
            expr: AggregateExpression,
            buffers: Seq[Attribute])
        val aggEntries = partialFns.map { case (ae, targetFn) =>
          PartialEntry(
            ae.canonicalized,
            ae.copy(aggregateFunction = targetFn, mode = Partial),
            targetFn.aggBufferAttributes.map(_.newInstance()))
        }
        // Locality Theorem of Multiplicity: emit `partial_count(1)` iff any aggregate outside
        // this node needs row multiplicity.
        val ownedKeys = aggEntries.map(_.key).toSet
        val multAggOpt = Option.when(totalMultAggKeys.exists(!ownedKeys.contains(_))) {
          val countOne = Count(Literal(1))
          (AggregateExpression(countOne, Partial, isDistinct = false),
            countOne.aggBufferAttributes.head.newInstance())
        }
        val ownMultOpt = multAggOpt.map { case (_, attr) => attr }
        val partialAggs = aggEntries.map(_.expr) ++ multAggOpt.map { case (expr, _) => expr }
        val allBuffers = aggEntries.flatMap(_.buffers) ++ ownMultOpt
        val required = AttributeSet(keyPlan.groupingAttrs ++ partialAggs)
        val childProj = (plan.output.filter(required.contains) ++
          neededAliases.filter(a => required.contains(a.toAttribute)) ++
          keyPlan.pulledAliases).distinctBy(_.exprId)
        val pa = PartialAggregate(
          keyPlan.groupingAttrs, partialAggs, allBuffers, collapseTopProject(childProj, plan))
        PushResult(
          plan = pa,
          keyRewrites = keyPlan.keyRewrites,
          pushedBuffers = aggEntries.map(e => e.key -> PushedBuffer(e.buffers, ownMultOpt)).toMap,
          mults = ownMultOpt.toSeq)
      }

      // --- Step 4: Final Aggregate rewrite ---

      private def rewriteFinalAggregate(res: PushResult): Aggregate = {
        val rewrittenByKey = distinctAggs.map { ae =>
          val key = ae.canonicalized
          val fn = ae.aggregateFunction.asInstanceOf[SplittableAggregate]
          val pushed = res.pushedBuffers.get(key)
          val otherMults =
            res.mults.filterNot(m => pushed.flatMap(_.ownMult).exists(_.exprId == m.exprId))
          key -> ae.copy(
            aggregateFunction = fn.mergeScaled(pushed.map(_.attrs), otherMults),
            mode = Complete)
        }.toMap

        val newAggExprs = agg.aggregateExpressions.map { expr =>
          expr.transformDown {
            case ae: AggregateExpression => rewrittenByKey(ae.canonicalized)
          }.asInstanceOf[NamedExpression]
        }
        val aggRefs = AttributeSet(agg.groupingExpressions ++ newAggExprs)
        val missingTopAliases = topProjList.collect {
          case a: Alias if !res.plan.outputSet.contains(a.toAttribute) &&
            aggRefs.contains(a.toAttribute) => a
        }
        val mergeProj =
          (res.plan.output.filter(aggRefs.contains) ++ missingTopAliases).distinctBy(_.exprId)
        agg.copy(
          aggregateExpressions = newAggExprs,
          child = collapseTopProject(mergeProj, res.plan))
      }
    }
  }

  // ===============================================================================================
  // 4. SetDeduplication: duplicate-agnostic recursive partial deduplication
  // ===============================================================================================

  private object SetDeduplication {

    private def isSetJoinType(jt: JoinType): Boolean = jt match {
      case Inner | LeftOuter | RightOuter | FullOuter | Cross => true
      case _ => false
    }

    def deduplicateDistinctJoin(
        agg: Aggregate,
        projOpt: Option[Seq[NamedExpression]],
        j: Join,
        guard: SafetyGuard,
        policy: PushPolicy): Option[LogicalPlan] = {
      val allDistinct = !agg.aggregateExpressions.exists(_.exists {
        case ae: AggregateExpression => !ae.isDistinct
        case _ => false
      })
      if (policy.isShuffleBoundary(j) && isSetJoinType(j.joinType) && allDistinct) {
        deduplicateJoinChildren(j, isTopLevel = true, guard, policy).map { newJoin =>
          agg.copy(child = projOpt.map(Project(_, newJoin)).getOrElse(newJoin))
        }
      } else {
        None
      }
    }

    def deduplicate(
        plan: LogicalPlan,
        isTopLevel: Boolean,
        guard: SafetyGuard,
        policy: PushPolicy): Option[LogicalPlan] = {
      if (plan.isStreaming || guard.isProtected(plan) || hasDirectPartialAggregate(plan)) {
        return None
      }
      val descended = plan match {
        case JoinWithOptionalProject(projOpt, j)
            if projOpt.forall(_.forall(_.deterministic)) &&
              j.condition.forall(_.deterministic) &&
              policy.isShuffleBoundary(j) &&
              isSetJoinType(j.joinType) =>
          deduplicateJoinChildren(j, isTopLevel = false, guard, policy).map { newJoin =>
            projOpt.map(Project(_, newJoin)).getOrElse(newJoin)
          }
        case _ => None
      }
      descended.orElse(tryDeduplicateNode(plan, isTopLevel, policy))
    }

    private def deduplicateJoinChildren(
        join: Join,
        isTopLevel: Boolean,
        guard: SafetyGuard,
        policy: PushPolicy): Option[Join] = {
      val newLeft = deduplicate(join.left, isTopLevel, guard, policy)
      val newRight = deduplicate(join.right, isTopLevel, guard, policy)
      guard.safeRebuildJoin(join, newLeft, newRight) { (l, r) =>
        val newJoin = join.copy(left = l.getOrElse(join.left), right = r.getOrElse(join.right))
        (newJoin, newJoin)
      }
    }

    private def tryDeduplicateNode(
        plan: LogicalPlan,
        isTopLevel: Boolean,
        policy: PushPolicy): Option[PartialAggregate] = {
      val output = plan.output.distinctBy(_.exprId)
      val safeToDeduplicate = output.nonEmpty && output.forall { a =>
        hasExactKeyRepresentation(a.dataType) && RowOrdering.isOrderable(a.dataType)
      }
      Option.when(safeToDeduplicate &&
          policy.shouldPush(
            plan,
            ExpressionSet(output),
            isTopShuffleLevel = isTopLevel,
            allowSpeculative = isTopLevel)) {
        PartialAggregate(output, Nil, Nil, plan)
      }
    }
  }

  // ===============================================================================================
  // 5. Pure expression & plan utilities
  // ===============================================================================================

  private object JoinWithOptionalProject {
    def unapply(plan: LogicalPlan): Option[(Option[Seq[NamedExpression]], Join)] = plan match {
      case j: Join => Some((None, j))
      case Project(projectList, j: Join) => Some((Some(projectList), j))
      case _ => None
    }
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

  private def hasExactKeyRepresentation(dataType: DataType): Boolean =
    UnsafeRowUtils.isBinaryStable(dataType) &&
      !NormalizeFloatingNumbers.needNormalize(dataType) &&
      !dataType.existsRecursively(_.isInstanceOf[UserDefinedType[_]])

  /**
   * Whether `expr` can be evaluated safely on every row of a pushed join side before the join
   * filters rows out. Delegates to [[ExprUtils.canEvaluateUnconditionally]] with rule-local
   * non-throwing operators that do not need [[ExprUtils.isTotalOperator]]'s equality-substitution
   * guarantee.
   */
  private def canPushUnconditionally(expr: Expression): Boolean =
    ExprUtils.canEvaluateUnconditionally(expr, isRuleLocalNoThrow)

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
}
