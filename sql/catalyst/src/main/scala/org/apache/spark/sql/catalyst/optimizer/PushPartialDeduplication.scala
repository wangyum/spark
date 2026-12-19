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
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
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
 * Inserts map-side-only, group-only [[PartialAggregate]] operators below duplicate-agnostic join
 * inputs when CBO estimates a worthwhile reduction:
 *  - the right side of a non-broadcast `LeftSemi` or `LeftAnti` join;
 *  - either side of an `Inner`, outer, or `Cross` join directly beneath an [[Aggregate]] whose
 *    aggregate functions are all `DISTINCT` (including `GROUP BY`-only / `SELECT DISTINCT`).
 *
 * Runs after [[PushPartialAggregationThroughJoin]], which handles inner equi-joins first
 * (including group-only inner equi-joins with mixed float/collated sides or complex join keys).
 * Also hosts the compact shared primitives (uniqueness, key-exactness, broadcast/DPP protection,
 * and subquery-aware traversal) used by both rules.
 */
object PushPartialDeduplication extends Rule[LogicalPlan]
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
          if isEligibleDistinctJoin(agg, groupingExps, aggExps, projectListOpt, j) =>
        deduplicateJoinChildren(j, dppProtected).map { newJoin =>
          agg.copy(child = projectListOpt.map(Project(_, newJoin)).getOrElse(newJoin))
        }.getOrElse(agg)
    }
  }

  private def isEligibleDistinctJoin(
      agg: Aggregate,
      groupingExps: Seq[Expression],
      aggExps: Seq[NamedExpression],
      projectListOpt: Option[Seq[NamedExpression]],
      j: Join): Boolean = {
    j.joinType match {
      case Inner | LeftOuter | RightOuter | FullOuter | Cross =>
        !agg.isStreaming &&
          !hasDirectPartialAggregate(j) &&
          isSupportedJoin(j) &&
          j.condition.forall(_.deterministic) &&
          groupingExps.forall(_.deterministic) &&
          aggExps.forall(_.deterministic) &&
          projectListOpt.forall(_.forall(_.deterministic)) &&
          aggExps.forall(_.collect { case ae: AggregateExpression => ae }.forall(_.isDistinct))
      case _ => false
    }
  }

  /**
   * Recursively pushes group-only [[PartialAggregate]] down a duplicate-agnostic (Set-context)
   * join tree (e.g. the right subtree of `LeftSemi`/`LeftAnti` or a child of a `DISTINCT` join),
   * deduplicating the deepest reducible leaves first and falling back to wrapping `plan` itself.
   */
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
    if (newLeft.isEmpty && newRight.isEmpty) {
      None
    } else {
      val newJoin =
        join.copy(left = newLeft.getOrElse(join.left), right = newRight.getOrElse(join.right))
      Option.when(preservesBroadcastPlan(join, newJoin, dppProtected))(newJoin)
    }
  }

  /**
   * Wraps `plan` in a group-only [[PartialAggregate]] over its own output when safe and CBO
   * estimates a worthwhile reduction. Requires non-empty, exact-key, orderable output columns so
   * hash aggregation never collapses distinct `-0.0`/`0.0`, `NaN`, or non-binary-collation values
   * and never falls back to `SortAggregateExec`.
   */
  private def tryPartialDeduplicate(plan: LogicalPlan): Option[PartialAggregate] = {
    if (!conf.useHashAggregation || isAlreadyReduced(plan, ExpressionSet(plan.output))) {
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
  // Shared primitives for PartialAggregate pushdown rules
  // ===============================================================================================

  /**
   * Whether `plan` already contains a [[PartialAggregate]] reachable through [[Project]]/[[Join]]
   * without crossing an enclosing [[Aggregate]] (used to guarantee Once-batch idempotence across
   * multi-way join trees while still allowing nested `Aggregate -> Join` plans to optimize).
   */
  private[optimizer] def hasDirectPartialAggregate(plan: LogicalPlan): Boolean = plan match {
    case _: PartialAggregate => true
    case _: Aggregate => false
    case Project(_, child) => hasDirectPartialAggregate(child)
    case j: Join => hasDirectPartialAggregate(j.left) || hasDirectPartialAggregate(j.right)
    case _ => false
  }

  /** Matches a [[Join]], optionally wrapped in a [[Project]]. */
  private[optimizer] object JoinWithOptionalProject {
    def unapply(plan: LogicalPlan): Option[(Option[Seq[NamedExpression]], Join)] = plan match {
      case j: Join => Some((None, j))
      case Project(projectList, j: Join) => Some((Some(projectList), j))
      case _ => None
    }
  }

  private[optimizer] def meetsBenefitRatio(ratio: Double): Boolean =
    ratio <= conf.partialAggregationOptimizationBenefitRatio

  /**
   * Whether two values of `dataType` that hash/compare equal in a `HashAggregateExec` grouping key
   * are guaranteed to be bit-identical (excluding non-binary collations, floating-point types, and
   * UDTs).
   */
  private[optimizer] def hasExactKeyRepresentation(dataType: DataType): Boolean =
    UnsafeRowUtils.isBinaryStable(dataType) &&
      !NormalizeFloatingNumbers.needNormalize(dataType) &&
      !dataType.existsRecursively(_.isInstanceOf[UserDefinedType[_]])

  /**
   * Whether `plan` is already reduced with respect to `groupingExps`: an [[Aggregate]],
   * [[PartialAggregate]], [[Project]] directly over a [[PartialAggregate]], or a plan with a
   * global distinct key contained in `groupingExps`.
   */
  private[optimizer] def isAlreadyReduced(
      plan: LogicalPlan,
      groupingExps: ExpressionSet): Boolean = plan match {
    case _: Aggregate | _: PartialAggregate | Project(_, _: PartialAggregate) => true
    case _ => plan.distinctKeys.exists(_.subsetOf(groupingExps))
  }

  // A broadcast hash join avoids shuffling the streamed side, so a partial aggregation before it
  // only pays off when row-count statistics prove the join expands rows by more than 2x.
  private[optimizer] def isSupportedJoin(join: Join): Boolean =
    !canPlanAsBroadcastHashJoin(join, conf) ||
      join.stats.rowCount.exists { joinCnt =>
        join.children.flatMap(_.stats.rowCount).maxOption.exists(maxCnt => joinCnt > maxCnt * 2)
      }

  // Reject rewrites whose conservative PartialAggregate stats either demote an existing static
  // BroadcastHashJoin to SortMergeJoin or flip/preempt broadcasting a DPP-protected build side.
  private[optimizer] def preservesBroadcastPlan(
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

  // ===============================================================================================
  // DPP broadcast-reuse protection & subquery-aware traversal
  // ===============================================================================================

  private[optimizer] def isDppProtected(
      side: LogicalPlan,
      dppProtected: Set[LogicalPlan]): Boolean =
    dppProtected.nonEmpty && dppProtected.contains(withoutDppFilters(side).canonicalized)

  /**
   * Canonicalized (DPP-filter-stripped) plans that must not be rewritten in order to preserve
   * dynamic partition pruning (DPP) broadcast reuse under both static BHJ and AQE dynamic BHJ.
   */
  private[optimizer] def dppProtectedPlans(plan: LogicalPlan): Set[LogicalPlan] = {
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

  /**
   * Bottom-up rewrite across `plan` and all non-DPP subqueries, deliberately skipping
   * [[DynamicPruningSubquery]] build plans so frozen DPP snapshots stay intact.
   */
  private[optimizer] def transformUpSkippingDppBuildPlans(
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
