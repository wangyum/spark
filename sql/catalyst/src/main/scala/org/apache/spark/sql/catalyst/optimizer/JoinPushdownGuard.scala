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
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.{AggregateEstimation, EstimationUtils}
import org.apache.spark.sql.catalyst.trees.TreePattern.{DYNAMIC_PRUNING_SUBQUERY, PLAN_EXPRESSION}
import org.apache.spark.sql.catalyst.trees.TreePatternBits
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, UserDefinedType}

/**
 * Shared safety, shuffle-boundary, and profitability guardrails used by both
 * [[PushPartialAggregationThroughJoin]] (logical algebraic multiset pushdown) and physical
 * pre-shuffle deduplication (`InsertPartialDeduplication`).
 */
private[sql] object JoinPushdownGuard extends PredicateHelper with JoinSelectionHelper {

  object JoinWithOptionalProject {
    def unapply(plan: LogicalPlan): Option[(Option[Seq[NamedExpression]], Join)] = plan match {
      case j: Join => Some((None, j))
      case Project(projectList, j: Join) => Some((Some(projectList), j))
      case _ => None
    }
  }

  def hasExactKeyRepresentation(dataType: DataType): Boolean =
    UnsafeRowUtils.isBinaryStable(dataType) &&
      !NormalizeFloatingNumbers.needNormalize(dataType) &&
      !dataType.existsRecursively(_.isInstanceOf[UserDefinedType[_]])

  def hasDirectPartialAggregate(plan: LogicalPlan): Boolean = plan match {
    case _: PartialAggregate => true
    case _: Aggregate => false
    case Project(_, child) => hasDirectPartialAggregate(child)
    case Filter(_, child) => hasDirectPartialAggregate(child)
    case Sort(_, _, child, _) => hasDirectPartialAggregate(child)
    case r: RepartitionOperation => hasDirectPartialAggregate(r.child)
    case r: RebalancePartitions => hasDirectPartialAggregate(r.child)
    // A `PartialAggregate` on the right side of `LeftSemi`/`LeftAnti` only deduplicates the
    // semi-join filter input and does not affect the left output stream feeding an outer Aggregate.
    case Join(left, _, LeftSemiOrAnti(_), _, _) => hasDirectPartialAggregate(left)
    case j: Join => hasDirectPartialAggregate(j.left) || hasDirectPartialAggregate(j.right)
    case _ => false
  }

  def isExpandingJoin(join: Join): Boolean =
    !AggregateEstimation.isCartesianFallbackJoin(join) &&
      join.stats.rowCount.exists { joinCnt =>
        join.children.flatMap(_.stats.rowCount).maxOption.exists(maxCnt => joinCnt > maxCnt * 2)
      }

  def isShuffleBoundary(join: Join, conf: SQLConf): Boolean =
    getQualifiedBroadcastBuildSide(join, conf).isEmpty || isExpandingJoin(join)

  def hasDeeperShuffle(plan: LogicalPlan, conf: SQLConf): Boolean = plan match {
    case j: Join if isShuffleBoundary(j, conf) => true
    case j: Join =>
      val (probeLeft, probeRight) = splittableProbeSides(j, conf)
      (probeLeft && hasDeeperShuffle(j.left, conf)) ||
        (probeRight && hasDeeperShuffle(j.right, conf))
    case Project(projList, child) if projList.forall(_.isInstanceOf[Attribute]) =>
      hasDeeperShuffle(child, conf)
    case _ => false
  }

  /**
   * Shuffle-Boundary Principle: on a shuffle or >2x expanding join, allow all splittable sides;
   * on a non-expanding broadcast join, never descend into its build side and only descend into its
   * probe side if a deeper shuffle or expanding join lies beneath it.
   */
  def allowedSides(
      join: Join,
      isBoundary: Boolean,
      conf: SQLConf): (Boolean, Boolean) = {
    if (isBoundary) {
      splittableSides(join.joinType)
    } else {
      val (probeLeft, probeRight) = splittableProbeSides(join, conf)
      (probeLeft && hasDeeperShuffle(join.left, conf),
        probeRight && hasDeeperShuffle(join.right, conf))
    }
  }

  private def splittableSides(jt: JoinType): (Boolean, Boolean) =
    jt match {
      case Inner => (true, true)
      case LeftOuter | LeftSemi | LeftAnti => (true, false)
      case RightOuter => (false, true)
      case _ => (false, false)
    }

  private def splittableProbeSides(j: Join, conf: SQLConf): (Boolean, Boolean) = {
    val (sideLeft, sideRight) = splittableSides(j.joinType)
    getQualifiedBroadcastBuildSide(j, conf) match {
      case Some(BuildLeft) => (false, sideRight)
      case Some(BuildRight) => (sideLeft, false)
      case None => (sideLeft, sideRight)
    }
  }

  private val SMALL_COUNT_BROADCAST_MULTIPLIER = 8L
  private val SMALL_COUNT_MIN_ASYMMETRY_FACTOR = 100L
  private val DEFAULT_SMALL_COUNT_BASE_BYTES = 10L * 1024 * 1024

  /**
   * Profitability gate aligned with Spark's [[AggregateEstimation]] cardinality model:
   *  - Never pushes an already-reduced or unique input.
   *  - With CBO row-count and column stats: pushes iff the estimated upper-bound group reduction
   *    ratio is at most `maxReductionRatio` and below the unique-key error band
   *    `1 - ndvMaxError`.
   *  - Without CBO or when stats are missing/unestimable:
   *    - `maxReductionRatio == 1.0`: allows pushing when `allowNoStatsAtOne` is true (acting as a
   *      no-stats push hint while still blocking unique inputs whenever stats are present).
   *    - `maxReductionRatio < 1.0`: rejects unless `allowNoStatsFallback` is true (used only for
   *      small asymmetric opposite-side `PartialCount` when adaptive partial aggregation is on).
   */
  def shouldPush(
      plan: LogicalPlan,
      groupingExps: ExpressionSet,
      conf: SQLConf,
      allowNoStatsAtOne: Boolean = true,
      allowNoStatsFallback: Boolean = false): Boolean = {
    if (isAlreadyReduced(plan, groupingExps, conf)) {
      return false
    }
    val maxRatio = conf.pushPartialAggregationThroughJoinMaxReductionRatio
    val uniqueBand = 1.0 - conf.ndvMaxError
    if (!conf.cboEnabled || plan.stats.rowCount.isEmpty) {
      if (maxRatio == 1.0) allowNoStatsAtOne else allowNoStatsFallback
    } else if (maxRatio == 1.0) {
      AggregateEstimation.estimateGroupReductionRatio(plan, groupingExps.toSeq) match {
        case Some(r) if r < uniqueBand => true
        case _ =>
          val provenUnique = AggregateEstimation
            .estimateInjectiveReductionRatio(plan, groupingExps.toSeq)
            .exists(_ >= uniqueBand)
          !provenUnique && allowNoStatsAtOne
      }
    } else {
      AggregateEstimation.estimateGroupReductionRatio(plan, groupingExps.toSeq)
        .map(r => r <= maxRatio && r < uniqueBand)
        .getOrElse {
          allowNoStatsFallback && !AggregateEstimation
            .estimateInjectiveReductionRatio(plan, groupingExps.toSeq)
            .exists(_ >= uniqueBand)
        }
    }
  }

  /**
   * Without column statistics (e.g. CBO disabled), allow opposite-side `PartialCount` only on a
   * small leaf scan joining against a much larger inner shuffle partner when runtime pass-through
   * (`adaptivePartialAggregation`) is enabled. A non-reducing side adds negligible work and passes
   * through at runtime, whereas a duplicating dimension (such as TPC-DS Q24a/Q24b
   * `customer_address`) avoids large join fanout and can shrink below the broadcast threshold.
   */
  def canSpeculateSmallCount(
      side: LogicalPlan,
      otherSide: LogicalPlan,
      isInnerShuffleJoin: Boolean,
      conf: SQLConf): Boolean = {
    if (!isInnerShuffleJoin || !conf.adaptivePartialAggregationEnabled ||
        !isSimpleScanSubtree(side)) {
      return false
    }
    val baseThreshold =
      if (conf.autoBroadcastJoinThreshold > 0) conf.autoBroadcastJoinThreshold
      else DEFAULT_SMALL_COUNT_BASE_BYTES
    val maxSideBytes = BigInt(baseThreshold) * SMALL_COUNT_BROADCAST_MULTIPLIER
    val sideBytes = side.stats.sizeInBytes
    val otherBytes = otherSide.stats.sizeInBytes
    sideBytes > 0 && sideBytes <= maxSideBytes &&
      otherBytes >= sideBytes * SMALL_COUNT_MIN_ASYMMETRY_FACTOR
  }

  private def isSimpleScanSubtree(plan: LogicalPlan): Boolean = plan match {
    case _: LeafNode => true
    case Project(_, child) => isSimpleScanSubtree(child)
    case Filter(_, child) => isSimpleScanSubtree(child)
    case _ => false
  }

  private def isAlreadyReduced(
      plan: LogicalPlan,
      groupingExps: ExpressionSet,
      conf: SQLConf): Boolean =
    plan match {
      case _: Aggregate | _: PartialAggregate | Project(_, _: PartialAggregate) => true
      case _ =>
        plan.maxRows.exists(_ <= 1L) ||
          plan.distinctKeys.exists(_.subsetOf(DistinctKeyVisitor.joinKeySet(groupingExps.toSeq))) ||
          plan.stats.rowCount.exists { rows =>
            rows <= 1L || (conf.cboEnabled && groupingExps.exists {
              case a: Attribute =>
                plan.stats.attributeStats.get(a).flatMap(_.distinctCount).exists(_ >= rows)
              case _ => false
            })
          }
    }

  /**
   * Protects `DynamicPruningSubquery` build plans and enforces broadcast-plan preservation
   * (with automatic build-side rollback) on every rewritten `Join`.
   */
  final class SafetyGuard private (protectedPlans: Set[LogicalPlan], conf: SQLConf) {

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
     * Rebuilds `join` from pushed child results while guaranteeing broadcast-plan, budget, and
     * DPP preservation. If pushing both sides violates preservation on a broadcast join, retries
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
          getQualifiedBroadcastBuildSide(join, conf) match {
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
      (getQualifiedBroadcastBuildSide(oldJoin, conf),
        getQualifiedBroadcastBuildSide(newJoin, conf)) match {
        case (Some(_), None) => false
        case (None, Some(BuildLeft)) => !isProtected(oldJoin.right)
        case (None, Some(BuildRight)) => !isProtected(oldJoin.left)
        // Never flip a broadcast join's build side (protects both DPP and ordinary ReuseExchange).
        case (Some(oldSide), Some(newSide)) if oldSide != newSide => false
        case (Some(oldSide), Some(_)) =>
          val (oldSidePlan, newSidePlan) =
            if (oldSide == BuildLeft) (oldJoin.left, newJoin.left)
            else (oldJoin.right, newJoin.right)
          (newSidePlan eq oldSidePlan) || buildSideWithinBroadcastBudget(oldSidePlan, newSidePlan)
        case _ => true
      }
    }

    /**
     * Guards a size-qualified broadcast build side against buffer-width inflation hidden by
     * `PartialAggregate`'s `childStats.sizeInBytes` cap. If proportional width scaling would push
     * the build side above the broadcast threshold under pass-through, allow it only when CBO
     * proves at least a 2x net byte reduction after accounting for the wider buffer rows.
     */
    private def buildSideWithinBroadcastBudget(
        oldSidePlan: LogicalPlan,
        newSidePlan: LogicalPlan): Boolean = {
      val threshold = if (oldSidePlan.stats.isRuntime) {
        conf.getConf(SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD)
          .getOrElse(conf.autoBroadcastJoinThreshold)
      } else {
        conf.autoBroadcastJoinThreshold
      }
      val oldSize = oldSidePlan.stats.sizeInBytes
      if (threshold < 0 || oldSize > threshold) {
        return true
      }
      val oldRowSize =
        EstimationUtils.getSizePerRow(oldSidePlan.output, oldSidePlan.stats.attributeStats)
      val newRowSize =
        EstimationUtils.getSizePerRow(newSidePlan.output, newSidePlan.stats.attributeStats)
      val uncappedSize = (oldSize * newRowSize) / oldRowSize
      if (uncappedSize <= threshold) {
        true
      } else if (!conf.cboEnabled) {
        false
      } else {
        val topPa = newSidePlan match {
          case pa: PartialAggregate => Some(pa)
          case Project(_, pa: PartialAggregate) => Some(pa)
          case _ => None
        }
        topPa.exists { pa =>
          AggregateEstimation
            .estimateGroupReductionRatio(pa.child, pa.groupingExpressions)
            .exists(ratio => uncappedSize.toDouble * ratio <= oldSize.toDouble * 0.5)
        }
      }
    }
  }

  object SafetyGuard {
    def apply(plan: LogicalPlan, conf: SQLConf): SafetyGuard = {
      val protectedPlans = if (!conf.exchangeReuseEnabled ||
          !plan.containsPattern(DYNAMIC_PRUNING_SUBQUERY)) {
        Set.empty[LogicalPlan]
      } else {
        // Protect every plan (and its subtree/subqueries) referenced by a DynamicPruningSubquery
        // so static and AQE dynamic broadcast reuse never lose their DPP build plan. Track visited
        // nodes by their unstripped canonical form so a DPP-only `Filter(dpp, child)` (whose
        // stripped form equals `child`) never short-circuits recursion into `child`.
        val result = mutable.HashSet.empty[LogicalPlan]
        val visited = mutable.HashSet.empty[LogicalPlan]
        def protect(p: LogicalPlan): Unit = {
          if (visited.add(p.canonicalized)) {
            result.add(withoutDppFilters(p).canonicalized)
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
}
