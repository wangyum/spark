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

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, BuildSide, JoinSelectionHelper, NormalizeFloatingNumbers}
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.trees.TreePattern.{DYNAMIC_PRUNING_SUBQUERY, PLAN_EXPRESSION}
import org.apache.spark.sql.catalyst.trees.TreePatternBits
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, UserDefinedType}

/**
 * Shared safety, shuffle-boundary, and profitability guardrails used by logical multiset pushdown
 * ([[PushPartialAggregationThroughJoin]]) and physical shuffle deduplication
 * ([[InsertPartialDeduplication]]).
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
    case Join(left, _, LeftSemiOrAnti(_), _, _) => hasDirectPartialAggregate(left)
    case j: Join => hasDirectPartialAggregate(j.left) || hasDirectPartialAggregate(j.right)
    case _ => false
  }

  def isExpandingJoin(join: Join): Boolean =
    !PartialAggregateCost.isCartesianFallbackJoin(join) &&
      join.stats.rowCount.exists { joinCnt =>
        join.children.flatMap(_.stats.rowCount).maxOption.exists(maxCnt => joinCnt > maxCnt * 2)
      }

  private def broadcastBuildSide(join: Join, conf: SQLConf): Option[BuildSide] = join match {
    case j @ ExtractEquiJoinKeys(joinType, leftKeys, rightKeys, _, _, _, _, hint) =>
      if (!leftKeys.forall(e => UnsafeRowUtils.isBinaryStable(e.dataType)) ||
          !rightKeys.forall(e => UnsafeRowUtils.isBinaryStable(e.dataType))) {
        None
      } else {
        getBroadcastBuildSide(j, hintOnly = true, conf).orElse {
          val nonBroadcastHintOverrides =
            (hintToSortMergeJoin(hint) && joinType != LeftSingle &&
              RowOrdering.isOrderable(leftKeys)) ||
              (hintToShuffleReplicateNL(hint) && joinType.isInstanceOf[InnerLike] &&
                !hintToNotBroadcastAndReplicate(hint))
          if (nonBroadcastHintOverrides) None else getBroadcastHashJoinBuildSide(j, conf)
        }
      }
    case _ => None
  }

  def isShuffleBoundary(join: Join, conf: SQLConf): Boolean =
    broadcastBuildSide(join, conf).isEmpty || isExpandingJoin(join)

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
   * Shuffle-Boundary Principle: on a shuffle or >2x expanding join allow all splittable sides
   * (so >2x expanding broadcast joins like TPC-DS Q24a can collapse M:N build-side duplicates
   * while `byteExpansionFactor` keeps net bytes shrinking); on a non-expanding broadcast join
   * never descend into its build side and only descend into its probe side if a deeper shuffle or
   * expanding join lies beneath it.
   */
  def allowedSides(join: Join, isBoundary: Boolean, conf: SQLConf): (Boolean, Boolean) = {
    if (isBoundary) {
      splittableSides(join.joinType)
    } else {
      val (probeLeft, probeRight) = splittableProbeSides(join, conf)
      (probeLeft && hasDeeperShuffle(join.left, conf),
        probeRight && hasDeeperShuffle(join.right, conf))
    }
  }

  private def splittableSides(jt: JoinType): (Boolean, Boolean) = jt match {
    case Inner => (true, true)
    case LeftOuter | LeftSemi | LeftAnti => (true, false)
    case RightOuter => (false, true)
    case _ => (false, false)
  }

  private def splittableProbeSides(j: Join, conf: SQLConf): (Boolean, Boolean) = {
    val (sideLeft, sideRight) = splittableSides(j.joinType)
    broadcastBuildSide(j, conf) match {
      case Some(BuildLeft) => (false, sideRight)
      case Some(BuildRight) => (sideLeft, false)
      case None => (sideLeft, sideRight)
    }
  }

  /**
   * Ratio of `UnsafeRow` output width to input width for a candidate pushed partial aggregation.
   * For schema-preserving group-only deduplication this is `1.0`; for buffered `PartialAggregate`
   * nodes whose aggregate buffers widen rows (e.g. `DeferredIntegralSum` or multiple aggregates
   * over a narrow column), compile-time CBO gating requires `ratio * byteExpansionFactor < 1.0`
   * so pushing strictly shrinks estimated shuffle byte volume relative to the unpushed input.
   */
  def byteExpansionFactor(inAttrs: Seq[Attribute], outAttrs: Seq[Attribute]): Double = {
    val inBytes = estimatedUnsafeRowBytes(inAttrs)
    if (inBytes > 0L) estimatedUnsafeRowBytes(outAttrs).toDouble / inBytes.toDouble else 1.0
  }

  private def estimatedUnsafeRowBytes(attrs: Seq[Attribute]): Long = {
    UnsafeRow.calculateBitSetWidthInBytes(attrs.size).toLong +
      attrs.map(a => if (UnsafeRow.isFixedLength(a.dataType)) 8L else 8L + a.dataType.defaultSize)
        .sum
  }

  /**
   * Profitability gate using [[PartialAggregateCost.estimatePerPartitionReductionRatio]]:
   *  - Never pushes an already-reduced or unique input.
   *  - With CBO row-count and column stats: pushes iff the estimated per-partition map-side group
   *    reduction ratio is at most `maxReductionRatio`, below the unique-key error band
   *    `1 - ndvMaxError`, and below the `UnsafeRow` byte-volume break-even
   *    (`ratio * byteExpansionFactor < 1.0`) whenever `maxReductionRatio < 1.0`.
   *  - Without CBO or when stats are missing/unestimable: pushes at most one shuffle boundary
   *    (`isTopShuffleLevel && allowNoStatsPush`).
   */
  def shouldPush(
      plan: LogicalPlan,
      groupingExps: ExpressionSet,
      isTopShuffleLevel: Boolean,
      allowNoStatsPush: Boolean,
      conf: SQLConf,
      byteExpansionFactor: Double = 1.0): Boolean = {
    if (isAlreadyReduced(plan, groupingExps)) {
      return false
    }
    val maxRatio = conf.pushPartialAggregationThroughJoinMaxReductionRatio
    if (!conf.cboEnabled || plan.stats.rowCount.isEmpty) {
      isTopShuffleLevel && allowNoStatsPush
    } else {
      val uniqueBand = 1.0 - conf.ndvMaxError
      PartialAggregateCost
        .estimatePerPartitionReductionRatio(plan, groupingExps.toSeq, conf) match {
        case Some(ratio) =>
          if (maxRatio == 1.0) {
            isTopShuffleLevel || ratio < uniqueBand
          } else {
            ratio <= maxRatio && ratio < uniqueBand && ratio * byteExpansionFactor < 1.0
          }
        case None =>
          if (!PartialAggregateCost.hasCartesianFallbackRowCount(plan) &&
              plan.stats.attributeStats.isEmpty) {
            isTopShuffleLevel && allowNoStatsPush
          } else {
            isTopShuffleLevel && maxRatio == 1.0
          }
      }
    }
  }

  def isAlreadyReduced(plan: LogicalPlan, groupingExps: ExpressionSet): Boolean = plan match {
    case _: Aggregate | _: PartialAggregate | Project(_, _: PartialAggregate) => true
    case _ =>
      plan.stats.rowCount.exists(_ <= 1) ||
        plan.distinctKeys.exists(_.subsetOf(DistinctKeyVisitor.joinKeySet(groupingExps.toSeq)))
  }

  /**
   * Protects `DynamicPruningSubquery` build plans (matching `InjectRuntimeFilter`'s DPP reuse
   * protection) and guarantees rewritten joins never lose or flip their broadcast build side.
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
     * Never lose or flip a broadcast join's build side, and never promote an SMJ into statically
     * broadcasting the side opposite a DPP-protected build plan (which would preempt AQE from
     * dynamically broadcasting the DPP build side).
     */
    def preservesBroadcast(oldJoin: Join, newJoin: Join): Boolean =
      (broadcastBuildSide(oldJoin, conf), broadcastBuildSide(newJoin, conf)) match {
        case (Some(oldSide), newSideOpt) => newSideOpt.contains(oldSide)
        case (None, Some(BuildLeft)) => !isProtected(oldJoin.right)
        case (None, Some(BuildRight)) => !isProtected(oldJoin.left)
        case _ => true
      }
  }

  object SafetyGuard {
    def apply(plan: LogicalPlan, conf: SQLConf): SafetyGuard = {
      if (!conf.exchangeReuseEnabled || !plan.containsPattern(DYNAMIC_PRUNING_SUBQUERY)) {
        return new SafetyGuard(Set.empty, conf)
      }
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
      new SafetyGuard(result.toSet, conf)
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
