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

import java.util.IdentityHashMap

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.trees.TreePattern.{DYNAMIC_PRUNING_SUBQUERY, PLAN_EXPRESSION}
import org.apache.spark.sql.catalyst.trees.TreePatternBits
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, UserDefinedType}

/**
 * Shared primitives for rules that push a map-side-only [[PartialAggregate]] below a join to
 * shrink its input before it runs: a CBO reduction-ratio estimate deciding whether doing so is
 * worth it, safe partition-local deduplication, protecting broadcast build sides relied on by
 * dynamic partition pruning (DPP), and reaching into subqueries. Mixed into both
 * [[PushPartialAggregationThroughJoin]] and [[DeduplicateRightSideOfLeftSemiAntiJoin]].
 */
private[optimizer] trait PartialAggregationHelper extends SQLConfHelper with PredicateHelper
  with JoinSelectionHelper {

  // ===============================================================================================
  // CBO reduction ratio & partition-local deduplication
  // ===============================================================================================

  /**
   * Whether a reduction ratio from [[estimatedReductionRatio]] clears the configured benefit
   * threshold, i.e. pushing a partial aggregation/dedup down is estimated to be worth it.
   */
  protected def meetsBenefitRatio(ratio: Double): Boolean =
    ratio <= conf.partialAggregationOptimizationBenefitRatio

  /**
   * Whether two values of `dataType` that hash/compare equal in a `HashAggregateExec` grouping key
   * are guaranteed to be bit-identical (so any deterministic expression over the column yields the
   * exact same result for every row in the group). Excludes non-binary collations, floating-point
   * types (whose `-0.0`/`0.0` and distinct `NaN` bit patterns are normalized), and UDTs.
   */
  protected def hasExactKeyRepresentation(dataType: DataType): Boolean = {
    UnsafeRowUtils.isBinaryStable(dataType) &&
      !NormalizeFloatingNumbers.needNormalize(dataType) &&
      !dataType.existsRecursively(_.isInstanceOf[UserDefinedType[_]])
  }

  /**
   * Wraps `plan` in a group-only [[PartialAggregate]] grouped by its own output, if a CBO
   * estimate says doing so would shrink it. Used both to dedup a semi/anti join's build side and,
   * per side, to push a distinct-only aggregate through an inner, outer, or cross join.
   *
   * Requires:
   *  - hash aggregation is enabled (`conf.useHashAggregation`) so planning does not fall back to
   *    a local `SortAggregateExec` + `SortExec`;
   *  - `plan` is not already reduced with respect to its full output row as [[isAlreadyReduced]]
   *    defines it: an aggregate operator, a [[Project]] directly over a [[PartialAggregate]], or a
   *    plan whose distinct keys make its full output row unique;
   *  - non-empty output (grouping by zero keys would compute one global aggregate row per
   *    partition, fabricating rows out of an empty input);
   *  - every output column is binary-stable (which also guarantees hash-aggregate grouping-key
   *    support without SortAggregateExec fallback), orderable (required by sort fallback on
   *    spill), and does not contain floating-point types: planning normalizes every
   *    `PartialAggregate` grouping key (`NormalizeFloatingNumbers.normalize`), turning `-0.0` into
   *    `0.0` and every `NaN` into one `NaN`, which would change the values a deduplication passes
   *    on to a later expression that can tell them apart (e.g. `CAST(d AS STRING)`). Also excludes
   *    a `UserDefinedType` whose hidden `sqlType` could wrap floats or non-binary collations.
   */
  protected def tryPartialDeduplicate(plan: LogicalPlan): Option[PartialAggregate] = {
    if (!conf.useHashAggregation || isAlreadyReduced(plan, ExpressionSet(plan.output))) {
      return None
    }
    val output = plan.output.distinctBy(_.exprId)
    if (output.isEmpty) {
      return None
    }
    val safeToDeduplicate = output.forall { a =>
      hasExactKeyRepresentation(a.dataType) && RowOrdering.isOrderable(a.dataType)
    }
    if (safeToDeduplicate && meetsBenefitRatio(estimatedReductionRatio(output, plan))) {
      Some(PartialAggregate(output, Nil, Nil, plan))
    } else {
      None
    }
  }

  /**
   * Whether `plan` is already reduced with respect to `groupingExps` and should not be wrapped in
   * another [[PartialAggregate]]:
   *  - an [[Aggregate]] (conservatively avoiding stacking another aggregate on top, even if its
   *    output drops some grouping keys) or [[PartialAggregate]] (whose own grouping keys are only
   *    partition-local and therefore excluded from `distinctKeys`, see
   *    [[DistinctKeyVisitor.visitPartialAggregate]]);
   *  - a [[Project]] directly over a [[PartialAggregate]];
   *  - a plan one of whose `distinctKeys` is a subset of `groupingExps` (so every input row
   *    already maps to a distinct group under `groupingExps`, e.g. a renamed/projected `Aggregate`
   *    or a `Distinct`; for full-row dedup with `ExpressionSet(plan.output)`, this is equivalent to
   *    `plan.distinctKeys.nonEmpty`).
   */
  protected def isAlreadyReduced(plan: LogicalPlan, groupingExps: ExpressionSet): Boolean =
    plan match {
      case _: Aggregate | _: PartialAggregate | Project(_, _: PartialAggregate) => true
      case _ => plan.distinctKeys.exists(_.subsetOf(groupingExps))
    }

  /**
   * Estimates the reduction ratio (estimated output groups / input rows, capped at 1.0) of
   * grouping `plan` by `groupingAttrs`. Returns `1.0` when row-count statistics are unavailable.
   *
   * Columns originating from the same leaf relation are combined using exponential backoff
   * (`d_1 * d_2^(1/2) * d_3^(1/4) ...` for `d_1 >= d_2 >= ...`) to model intra-table correlation
   * (e.g. `(ca_zip, ca_country, ca_state)` on `customer_address`), while columns from distinct
   * leaf relations are multiplied independently.
   *
   * Walks each attribute through projections, joins, and filters that do not directly constrain it
   * back to its unscaled leaf statistics and applies Yao's finite-population occupancy formula
   * `D0 * (1 - (1 - n / N0)^(N0 / D0))`. This intentionally diverges from
   * [[org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils.updateStat]],
   * which scales `distinctCount` linearly with `rowCount` (keeping `distinctCount / rowCount`
   * constant across selective filters on unrelated columns and falsely making filtered subtrees
   * look just as reducible as the unfiltered table). Runtime filters (`BloomFilterMightContain`,
   * [[DynamicPruning]], which this rule's own optimizer batch only ever sees in its logical
   * `DynamicPruningSubquery` form) are not estimated by `FilterEstimation` and are traversed
   * through like `IsNotNull`.
   */
  protected def estimatedReductionRatio(
      groupingAttrs: Seq[Attribute],
      plan: LogicalPlan): Double = {
    plan.stats.rowCount.filter(_ > 0).map { rows =>
      val rowCount = rows.toDouble
      val perOriginNdvs = new IdentityHashMap[LogicalPlan, mutable.HashMap[ExprId, Double]]()

      def recordNdv(attr: Attribute, p: LogicalPlan): Boolean = p match {
        case Project(projectList, child) =>
          projectList.find(_.exprId == attr.exprId) match {
            case Some(Alias(e, _)) if e.deterministic && e.references.isEmpty =>
              // A reference-free deterministic alias (e.g. a literal branch tag) takes at most
              // one distinct value, contributing factor 1.0 to the group count.
              true
            case Some(Alias(e, _)) if e.deterministic && e.references.size == 1 =>
              // A deterministic function of a single column (e.g. CHAR read-side padding) has at
              // most as many distinct values as the underlying column.
              recordNdv(e.references.head, child)
            case Some(_: Alias) =>
              false
            case _ =>
              recordNdv(attr, child)
          }
        case Filter(cond, child)
            if !splitConjunctivePredicates(cond).exists(pred =>
              !pred.isInstanceOf[IsNotNull] &&
                !pred.isInstanceOf[BloomFilterMightContain] &&
                !pred.isInstanceOf[DynamicPruning] &&
                pred.references.contains(attr)) =>
          recordNdv(attr, child)
        case Join(left, _, _, _, _) if left.outputSet.contains(attr) =>
          recordNdv(attr, left)
        case Join(_, right, _, _, _) if right.outputSet.contains(attr) =>
          recordNdv(attr, right)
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
            val expected = if (rowCount < n0 && d0 > 1.0 && d0 < n0) {
              d0 * (1.0 - math.pow(1.0 - rowCount / n0, n0 / d0))
            } else {
              d0.min(rowCount)
            }
            (findLeaf(p).getOrElse(p), expected)
          }
          ndvOpt.exists { case (origin, d) =>
            val ndvs = perOriginNdvs.computeIfAbsent(origin, _ => mutable.HashMap.empty)
            ndvs(attr.exprId) = ndvs.get(attr.exprId).fold(d)(_.min(d))
            true
          }
      }

      // Any grouping column without distinctCount stats bounds the group count only by `rowCount`,
      // so the combined ratio would always clamp to 1.0.
      if (!groupingAttrs.forall(recordNdv(_, plan))) {
        return 1.0
      }
      val estimatedGroups = perOriginNdvs.values().asScala.foldLeft(1.0) { (acc, ndvs) =>
        val sorted = ndvs.values.toSeq.sortBy(-_)
        var weight = 1.0
        var combined = 1.0
        sorted.foreach { d =>
          combined *= math.pow(d.max(1.0), weight)
          weight *= 0.5
        }
        acc * combined
      }
      (estimatedGroups / rowCount).min(1.0)
    }.getOrElse(1.0)
  }

  private def findLeaf(plan: LogicalPlan): Option[LeafNode] = plan match {
    case leaf: LeafNode => Some(leaf)
    case Filter(_, child) => findLeaf(child)
    case Project(_, child) => findLeaf(child)
    case _ => None
  }

  // ===============================================================================================
  // DPP broadcast protection & subquery-aware traversal
  // ===============================================================================================

  /**
   * Canonicalized plans anywhere in `plan` (and its non-DPP subqueries) that must not be rewritten
   * in order to preserve dynamic partition pruning (DPP) broadcast reuse.
   *
   * `PlanDynamicPruningFilters` / `PlanAdaptiveDynamicPruningFilters` only reuse a broadcast whose
   * build side has the exact same result as the [[DynamicPruningSubquery]]'s own build plan -- a
   * snapshot `PartitionPruning` captured when it ran, long before this rule. Reshaping the build
   * side (or any descendant or embedded non-DPP subquery inside it) breaks broadcast reuse,
   * silently degrading `onlyInBroadcast` filters to `true` and forcing non-`onlyInBroadcast`
   * filters to fall back to a duplicate `SubqueryExec`.
   *
   * Includes every such DPP-reused broadcast build side closed over all of its descendants and
   * embedded non-DPP subqueries.
   */
  protected def dppProtectedPlans(plan: LogicalPlan): Set[LogicalPlan] = {
    if (!conf.exchangeReuseEnabled || !plan.containsPattern(DYNAMIC_PRUNING_SUBQUERY)) {
      return Set.empty
    }
    val aqeBroadcastEnabled = conf.adaptiveExecutionEnabled &&
      conf.getConf(SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD)
        .getOrElse(conf.autoBroadcastJoinThreshold) >= 0
    val dppCanonicalPlans = mutable.HashSet.empty[LogicalPlan]
    val broadcastSides = new ArrayBuffer[LogicalPlan]()
    forEachNodeSkippingDpp(plan) {
      case Filter(condition, _) if condition.containsPattern(DYNAMIC_PRUNING_SUBQUERY) =>
        splitConjunctivePredicates(condition).foreach {
          case dpp: DynamicPruningSubquery =>
            dpp.reusablePlans.foreach { p =>
              dppCanonicalPlans += withoutDppFilters(p).canonicalized
            }
          case _ =>
        }
      case join: Join =>
        broadcastSides ++= potentialBroadcastBuildSides(join, aqeBroadcastEnabled)
      case _ =>
    }
    if (dppCanonicalPlans.isEmpty) {
      Set.empty
    } else {
      // Close each matched broadcast build side over its descendants and embedded non-DPP
      // subqueries locally (without walking or canonicalizing the rest of `plan`), since
      // rewriting anything inside it would diverge from the frozen `DynamicPruningSubquery`.
      val result = mutable.HashSet.empty[LogicalPlan]
      def addTree(p: LogicalPlan): Unit = {
        if (result.add(p.canonicalized)) {
          forEachNonDppSubquery(p)(addTree)
          p.children.foreach(addTree)
        }
      }
      broadcastSides.foreach { side =>
        if (dppCanonicalPlans.contains(withoutDppFilters(side).canonicalized)) {
          addTree(side)
        }
      }
      result.toSet
    }
  }

  // Join sides that may become a `BroadcastHashJoinExec` build side: the statically selected side,
  // or under AQE runtime broadcasting any equi-join side allowed by join type and hints.
  private def potentialBroadcastBuildSides(
      join: Join,
      aqeBroadcastEnabled: Boolean): Seq[LogicalPlan] = {
    def staticSide: Seq[LogicalPlan] = getBroadcastHashJoinBuildSide(join, conf).map {
      case BuildLeft => join.left
      case BuildRight => join.right
    }.toSeq
    if (!aqeBroadcastEnabled) {
      return staticSide
    }
    join match {
      case ExtractEquiJoinKeys(joinType, leftKeys, rightKeys, _, _, _, _, hint)
          if getBroadcastBuildSide(join, hintOnly = true, conf).isEmpty &&
            !hintToSortMergeJoin(hint) &&
            !hintToShuffleReplicateNL(hint) &&
            getShuffleHashJoinBuildSide(join, hintOnly = true, conf).isEmpty &&
            leftKeys.concat(rightKeys).forall(e => UnsafeRowUtils.isBinaryStable(e.dataType)) =>
        Seq(
          Option.when(canBuildBroadcastLeft(joinType) && !hintToNotBroadcastLeft(hint))(join.left),
          Option.when(
            canBuildBroadcastRight(joinType) && !hintToNotBroadcastRight(hint))(join.right)
        ).flatten
      case _ =>
        staticSide
    }
  }

  // `plan` with all DPP filter conjuncts stripped (traversing through `Project`/`Filter`/`Join`
  // so DPP filters pushed below a `Project` by `PushDownPredicates` still match frozen snapshots).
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
   * Like [[org.apache.spark.sql.catalyst.plans.QueryPlan.transformUpWithSubqueriesAndPruning]],
   * which this deliberately does NOT alias or wrap, because it never descends into a
   * [[DynamicPruningSubquery]]'s build plan, which must stay exactly what `PartitionPruning`
   * captured (see [[dppProtectedPlans]]) -- using the standard method here would silently
   * reintroduce the broadcast-reuse bug that this method guards against by never descending into
   * those build plans. Does not accept a `RuleId`, because both rules read plan-wide DPP state
   * computed per invocation and run in a `Once` batch (see `TreeNode.transformUpWithPruning`).
   */
  protected def transformUpSkippingDppBuildPlans(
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

  /**
   * Visits every node in `plan` and every non-DPP subquery reachable from it, at any nesting
   * depth. Never descends into a [[DynamicPruningSubquery]]'s build plan, which
   * [[dppProtectedPlans]] protects separately.
   */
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
