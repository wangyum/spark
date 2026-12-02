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

import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.types.{DataType, DecimalType, NumericType}

/**
 * Shared primitives for rules that push a map-side-only partial aggregation (tagged with
 * [[PartialAggregateHint]]) below a plan to shrink its input before it runs: a CBO row-count
 * estimate deciding whether doing so is worth it, and the plumbing to build the tagged
 * [[Aggregate]] itself. Mixed into [[PushPartialAggregationThroughJoin]] (pushes below an
 * equi-join) and [[DeduplicateRightSideOfLeftSemiAntiJoin]] (dedups a semi/anti join's probe
 * side) -- the only two rules that need it today.
 */
trait PartialAggregationSupport extends SQLConfHelper with PredicateHelper {

  /**
   * Whether grouping `plan` by `groupingExps` is expected to reduce its row count enough to be
   * worth it, per `conf.partialAggregationOptimizationBenefitRatio`. `joinKeys`, when there are
   * more than one (a composite equi-join), is used to avoid double-counting a join key's own
   * selectivity against its per-column distinct-count estimate.
   */
  def pushPartialAggHasBenefit(
      groupingExps: Seq[Expression],
      plan: LogicalPlan,
      joinKeys: Seq[Expression] = Nil): Boolean = {
    val ratio = effectiveRowCount(plan).map { rowCount =>
      if (groupingExps.isEmpty) {
        0.0
      } else {
        // Multiplying per-column distinct counts across all grouping columns (see
        // AggregateEstimation) assumes independence and overestimates combined groups for
        // correlated columns on the same table (e.g. a dimension table's natural key alongside a
        // derived attribute). Group columns by their originating leaf relation and take the
        // maximum conditional distinct count within each relation, while multiplying across
        // independent relations and across composite equi-join keys.
        val multiJoinKeySet =
          if (joinKeys.size > 1) AttributeSet(joinKeys) else AttributeSet.empty
        val perGroupDistinct = groupingExps.zipWithIndex.map { case (expr, idx) =>
          expectedDistinctCount(expr, plan, rowCount) match {
            case (Some(_), d) if expr.isInstanceOf[Attribute] &&
                multiJoinKeySet.contains(expr.asInstanceOf[Attribute]) =>
              (false, idx) -> d
            case (Some(origin), d) =>
              (true, System.identityHashCode(origin)) -> d
            case (None, d) =>
              (false, idx) -> d
          }
        }.groupMapReduce(_._1)(_._2)(math.max(_, _)).values
        (perGroupDistinct.product / rowCount).min(1.0)
      }
    }.getOrElse(1.0)
    ratio <= conf.partialAggregationOptimizationBenefitRatio
  }

  private def findLeaf(plan: LogicalPlan): Option[LeafNode] = plan match {
    case leaf: LeafNode => Some(leaf)
    case Filter(_, child) => findLeaf(child)
    case Project(_, child) => findLeaf(child)
    case _ => None
  }

  /**
   * Collects `(rawLeafRowCount, filterSelectivity)` for each leaf relation in an inner-join
   * subtree. `JoinEstimation` scales non-key column NDVs down after each join, which can mask the
   * selectivity of subsequent dimension filters in a multi-way star join; combining the leaf
   * filter selectivities directly bounds the surviving row count of the subtree.
   */
  private def collectLeafSelectivities(plan: LogicalPlan): Seq[(BigInt, Double)] = plan match {
    case Join(left, right, Inner, _, _) =>
      collectLeafSelectivities(left) ++ collectLeafSelectivities(right)
    case Project(_, child) =>
      collectLeafSelectivities(child)
    case Filter(_, child) =>
      findLeaf(child).flatMap { leaf =>
        for {
          filteredRows <- plan.stats.rowCount
          rawRows <- leaf.stats.rowCount if rawRows > 0
        } yield (rawRows, (filteredRows.toDouble / rawRows.toDouble).min(1.0))
      }.toSeq
    case leaf: LeafNode =>
      leaf.stats.rowCount.filter(_ > 0).map(r => (r, 1.0)).toSeq
    case _ => Nil
  }

  private def effectiveRowCount(plan: LogicalPlan): Option[Double] = {
    plan.stats.rowCount.filter(_ > 0).map { rowCount =>
      val leafSelectivities = collectLeafSelectivities(plan)
      if (leafSelectivities.size > 1) {
        val maxLeafRows = leafSelectivities.map(_._1).max.toDouble
        val combinedSelectivity = leafSelectivities.map(_._2).product
        rowCount.toDouble.min((maxLeafRows * combinedSelectivity).max(1.0))
      } else {
        rowCount.toDouble
      }
    }
  }

  /**
   * Resolves `attr` through projections, joins, and filters that do not directly constrain `attr`
   * back to its unscaled `(leafPlan, originRowCount, columnStat)`. `FilterEstimation` and
   * `JoinEstimation` scale every column's `distinctCount` down linearly with `rowCount` (via
   * `EstimationUtils.updateStat`), which keeps `distinctCount / rowCount` equal to the raw table
   * ratio even when filtering on other columns has shrunk the subtree to fewer rows than the
   * column's domain.
   */
  private def resolveOriginStats(
      attr: Attribute,
      plan: LogicalPlan): Option[(LogicalPlan, BigInt, ColumnStat)] = plan match {
    case Project(projectList, child) =>
      val underlying = projectList.collectFirst {
        case a @ Alias(inner: Attribute, _) if a.toAttribute.exprId == attr.exprId => inner
        // A deterministic function of a single column can have at most as many distinct values
        // as the column itself (e.g. the CHAR-type read-side padding Spark inserts for a CHAR(n)
        // column materializes it through a separate Project like this one), so resolving through
        // it to the underlying column's stats is a safe, if conservative, upper bound.
        case a @ Alias(e, _) if a.toAttribute.exprId == attr.exprId &&
            e.deterministic && e.references.size == 1 => e.references.head
      }.getOrElse(attr)
      resolveOriginStats(underlying, child)
    case Filter(cond, child)
        if !splitConjunctivePredicates(cond)
          .filterNot(_.isInstanceOf[IsNotNull])
          .exists(_.references.contains(attr)) =>
      resolveOriginStats(attr, child)
    case Join(left, _, _, _, _) if left.outputSet.contains(attr) =>
      resolveOriginStats(attr, left)
    case Join(_, right, _, _, _) if right.outputSet.contains(attr) =>
      resolveOriginStats(attr, right)
    case _ =>
      for {
        rows <- plan.stats.rowCount if rows > 0
        stat <- plan.stats.attributeStats.get(attr)
      } yield (findLeaf(plan).getOrElse(plan), rows, stat)
  }

  /**
   * Estimates the conditional distinct count of `expr` in a subtree of `rowCount` rows using
   * Yao's finite-population occupancy formula `D0 * (1 - (1 - n / N0)^(N0 / D0))`.
   */
  private def expectedDistinctCount(
      expr: Expression,
      plan: LogicalPlan,
      rowCount: Double): (Option[LogicalPlan], Double) = expr match {
    case a: Attribute =>
      resolveOriginStats(a, plan).flatMap { case (originPlan, originRows, columnStat) =>
        columnStat.distinctCount.map { distinctCount =>
          val adjusted =
            if (columnStat.nullCount.exists(_ > 0)) distinctCount + 1 else distinctCount
          val n0 = originRows.toDouble
          val d0 = adjusted.toDouble.min(n0)
          val expected = if (rowCount < n0 && d0 > 1.0 && d0 < n0) {
            d0 * (1.0 - math.pow(1.0 - rowCount / n0, n0 / d0))
          } else {
            d0.min(rowCount)
          }
          (Some(originPlan), expected)
        }
      }.getOrElse((None, rowCount))
    case _ =>
      (None, rowCount)
  }

  def partialAggregate(
      groupingExps: Seq[Expression],
      aggregateExps: Seq[NamedExpression],
      child: LogicalPlan): Aggregate = {
    Aggregate(groupingExps, aggregateExps, child, hint = Some(PartialAggregateHint))
  }

  /**
   * Wraps `plan` in a [[PartialAggregateHint]]-tagged aggregate grouped by its own output, if a
   * CBO estimate says doing so would shrink it. Used both to dedup a semi/anti join's probe side
   * and, per side, to push a distinct-only aggregate through a join of any type.
   */
  def tryPartialDeduplicate(plan: LogicalPlan): Option[Aggregate] = {
    if (!plan.isInstanceOf[Aggregate] && pushPartialAggHasBenefit(plan.output, plan)) {
      Some(partialAggregate(plan.output, plan.output, plan))
    } else {
      None
    }
  }

  def pushableAggExp(ae: AggregateExpression): Boolean = ae match {
    case AggregateExpression(Sum(e, _), Complete, false, None, _) =>
      e.dataType.isInstanceOf[NumericType]
    case AggregateExpression(_: Min | _: Max | _: First | _: Last, Complete, false, None, _) =>
      true
    case AggregateExpression(Average(e, _), Complete, false, None, _) =>
      e.dataType.isInstanceOf[NumericType]
    case _ => false
  }

  def pushableCountExp(ae: AggregateExpression): Boolean = ae match {
    case AggregateExpression(_: Count, Complete, false, None, _) => true
    case _ => false
  }
}

object PartialAggregationSupport {

  /**
   * Re-aggregating an already-widened decimal partial sum with `Sum` widens its precision a
   * second time (`DecimalType.bounded(precision + 10, scale)`). Narrow the outer `Sum` back to
   * the original `Sum`'s target type via `CheckOverflow` when the two precisions differ, rather
   * than narrowing the partial sum being fed into it: the partial sum may need the extra
   * precision room `Sum.resultType` gave it, since it can combine more than one row.
   */
  def coerceSumResultType(
      newSum: Expression,
      targetType: DataType,
      evalContext: NumericEvalContext): Expression = targetType match {
    case decType: DecimalType if newSum.dataType != decType =>
      CheckOverflow(newSum, decType, evalContext.evalMode != EvalMode.ANSI)
    case _ =>
      newSum
  }
}
