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

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.catalyst.analysis.ResolveTimeZone
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{AGGREGATE, JOIN}
import org.apache.spark.sql.types.{DataType, DecimalType, LongType, NumericType}

/**
 * Pushes a map-side-only partial aggregation below an inner equi-join (or below each side of a
 * distinct-only aggregate over any join type) to shrink the join's input before it runs.
 *
 * The partial aggregate is marked with [[PartialAggregateHint]] so that it is planned without a
 * shuffle (`AggUtils`/`SparkStrategies` plan it as a `Complete`-mode, no-shuffle hash aggregate),
 * and so that later passes of this rule, and the stats/column-pruning rules that run as part of
 * it, know not to push through it again. Grouping by the join keys on the pushed side preserves
 * the number of join matches per row, and a `COUNT(*)` carried alongside each pushed aggregate
 * records how many original rows it replaces, which `pushAggThroughJoin` uses to reconstruct the
 * exact original aggregate result (e.g. `sum(c)` becomes `sum(pushed_sum_c * other_side_cnt)`) on
 * top of the shrunk join. Whether pushing down is actually introduced is gated by
 * `pushPartialAggHasBenefit`, a CBO row-count estimate: without collected statistics the estimate
 * defaults to no reduction, so the rule is a no-op by default even when enabled.
 */
object PushPartialAggregationThroughJoin extends Rule[LogicalPlan]
  with JoinSelectionHelper
  with PredicateHelper {

  private def isPartial(plan: LogicalPlan): Boolean = plan match {
    case a: Aggregate => a.hint.contains(PartialAggregateHint)
    case _ => false
  }

  /**
   * Matches a [[Join]], optionally wrapped in a [[Project]], as a single shape so the `apply`
   * cases below don't need a separate branch for each.
   */
  private object JoinWithOptionalProject {
    def unapply(plan: LogicalPlan): Option[(Option[Seq[NamedExpression]], Join)] = plan match {
      case j: Join => Some((None, j))
      case Project(projectList, j: Join) => Some((Some(projectList), j))
      case _ => None
    }
  }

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
  private def originStats(
      attr: Attribute,
      plan: LogicalPlan): Option[(LogicalPlan, BigInt, ColumnStat)] = plan match {
    case Project(projectList, child) =>
      val underlying = projectList.collectFirst {
        case a @ Alias(inner: Attribute, _) if a.toAttribute.exprId == attr.exprId => inner
      }.getOrElse(attr)
      originStats(underlying, child)
    case Filter(cond, child)
        if !splitConjunctivePredicates(cond)
          .filterNot(_.isInstanceOf[IsNotNull])
          .exists(_.references.contains(attr)) =>
      originStats(attr, child)
    case Join(left, _, _, _, _) if left.outputSet.contains(attr) =>
      originStats(attr, left)
    case Join(_, right, _, _, _) if right.outputSet.contains(attr) =>
      originStats(attr, right)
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
      originStats(a, plan).flatMap { case (originPlan, originRows, columnStat) =>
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

  // A broadcast hash join already avoids a shuffle on the build side, and a partial aggregation
  // only helps there when it would shrink the broadcast by at least half.
  private def supportedJoin(join: Join): Boolean = {
    !(canPlanAsBroadcastHashJoin(join, conf) &&
      join.stats.rowCount.exists { joinCnt =>
        join.children.map(_.stats.rowCount).max.exists(maxCnt => joinCnt <= maxCnt * 2)
      })
  }

  private def canEvaluateOnly(expr: Expression, plan: LogicalPlan): Boolean =
    expr.references.nonEmpty && canEvaluate(expr, plan)

  private def split(
      expressions: Seq[NamedExpression],
      left: LogicalPlan,
      right: LogicalPlan): (Seq[NamedExpression], Seq[NamedExpression], Seq[NamedExpression]) = {
    val (leftExprs, rest) = expressions.partition(canEvaluateOnly(_, left))
    val (rightExprs, remainingExps) = rest.partition(canEvaluateOnly(_, right))
    (leftExprs, rightExprs, remainingExps)
  }

  private def toExpressionMap(aggExps: Seq[AggregateExpression]): Map[Expression, Alias] = {
    aggExps.distinctBy(_.aggregateFunction.canonicalized).map { a =>
      val name =
        s"_pushed_${a.aggregateFunction.prettyName}_${a.references.map(_.name).mkString("_")}"
      a.aggregateFunction.canonicalized -> Alias(a, name)()
    }.toMap
  }

  private def splitAggregateExpressions(
      aggExps: Seq[AggregateExpression],
      left: LogicalPlan,
      right: LogicalPlan): (Map[Expression, Alias], Map[Expression, Alias]) = {
    val (leftAggExprs, rest) = aggExps.partition(canEvaluateOnly(_, left))
    val rightAggExprs = rest.filter(canEvaluateOnly(_, right))
    (toExpressionMap(leftAggExprs), toExpressionMap(rightAggExprs))
  }

  private def defaultEvalContext: NumericEvalContext = NumericEvalContext.fromSQLConf(conf)

  /**
   * Re-aggregating an already-widened decimal partial sum with `Sum` widens its precision a
   * second time (`DecimalType.bounded(precision + 10, scale)`). Narrow the outer `Sum` back to
   * the original `Sum`'s target type via `CheckOverflow` when the two precisions differ.
   */
  private def coerceSumResultType(
      newSum: Expression,
      targetType: DataType,
      evalContext: NumericEvalContext): Expression = targetType match {
    case decType: DecimalType if newSum.dataType != decType =>
      CheckOverflow(newSum, decType, evalContext.evalMode != EvalMode.ANSI)
    case _ =>
      newSum
  }

  /**
   * Rewrites the aggregate expressions of the original (post-join) aggregate so that they read
   * from the pushed-down partial results instead of from the raw join output.
   *
   * When a side was not pushed down (`hasBenefit` is false), the original aggregate function is
   * kept as-is, except `COUNT` which is normalized to a `0`/`1` indicator so the caller can always
   * fold the per-side row multiplier in afterwards (see `pushAggThroughJoin`).
   */
  private def replaceAliasName(
      aliasMap: Map[Expression, Alias],
      hasBenefit: Boolean,
      otherSideCnt: Option[Attribute])(expr: NamedExpression): NamedExpression = {
    expr.mapChildren(_.transformUp {
      case AggregateExpression(e @ Sum(child, evalContext), Complete, false, None, _)
          if aliasMap.contains(e.canonicalized) =>
        val resultType = e.dataType
        // A Long row-count multiplier can overflow a narrow/high-scale decimal result type, so
        // route it through the overflow-safe LongDecimal first; a non-decimal result type (e.g.
        // DoubleType from AVG's pushed-down SUM) can safely take the cast directly.
        val countType =
          if (resultType.isInstanceOf[DecimalType]) DecimalType.LongDecimal else resultType
        val sumChild: Expression =
          if (hasBenefit) aliasMap(e.canonicalized).toAttribute else child
        val newChild = otherSideCnt
          .map(c => Multiply(sumChild.cast(resultType), c.cast(countType), evalContext))
          .getOrElse(sumChild)
        val newSum = coerceSumResultType(
          Sum(newChild, evalContext).toAggregateExpression(), resultType, evalContext)
        resultType match {
          case decType: DecimalType
              if (hasBenefit || otherSideCnt.isDefined) &&
                evalContext.evalMode != EvalMode.ANSI =>
            // Outside ANSI mode, both the pushed partial SUM (via CheckOverflowInSum) and the
            // row-count Multiply above return a plain SQL NULL on overflow, indistinguishable to
            // the outer SUM from "this partial group / input row had no value". Re-summing it
            // with a fresh SUM would then silently treat an overflowed contribution as zero
            // instead of propagating the overflow. Check `isGenuinelyNonEmpty` (via the pushed
            // COUNT when pushed down, or `!child.isNull` when not) against `IsNull(newChild)` so
            // any partial or multiplication overflow forces the final result to NULL.
            val isGenuinelyNonEmpty = if (hasBenefit) {
              Not(EqualTo(aliasMap(Count(child).canonicalized).toAttribute, Literal(0L)))
            } else {
              Not(IsNull(child))
            }
            val partialOverflowed = And(isGenuinelyNonEmpty, IsNull(newChild))
            If(Max(partialOverflowed).toAggregateExpression(), Literal(null, decType), newSum)
          case _ => newSum
        }
      case e: Count if aliasMap.contains(e.canonicalized) =>
        val child: Expression = if (hasBenefit) {
          aliasMap(e.canonicalized).toAttribute
        } else {
          If(e.children.map(IsNull).reduce(Or), Literal(0L, LongType), Literal(1L, LongType))
        }
        val newChild = otherSideCnt.map(Multiply(child, _, defaultEvalContext)).getOrElse(child)
        Sum(newChild, defaultEvalContext)
      case e @ (_: Min | _: Max | _: First | _: Last)
          if hasBenefit && aliasMap.contains(e.canonicalized) =>
        e.withNewChildren(Seq(aliasMap(e.canonicalized).toAttribute))
    }).asInstanceOf[NamedExpression]
  }

  private def pushableAggExp(ae: AggregateExpression): Boolean = ae match {
    case AggregateExpression(Sum(e, _), Complete, false, None, _) =>
      e.dataType.isInstanceOf[NumericType]
    case AggregateExpression(_: Min | _: Max | _: First | _: Last, Complete, false, None, _) =>
      true
    case AggregateExpression(Average(e, _), Complete, false, None, _) =>
      e.dataType.isInstanceOf[NumericType]
    case _ => false
  }

  private def pushableCountExp(ae: AggregateExpression): Boolean = ae match {
    case AggregateExpression(_: Count, Complete, false, None, _) => true
    case _ => false
  }

  private def deduplicateNamedExpressions(
      aggregateExpressions: Seq[NamedExpression]): Seq[NamedExpression] = {
    ExpressionSet(aggregateExpressions).toSeq.map(_.asInstanceOf[NamedExpression])
  }

  private def collectAggregateExprs(a: Aggregate): Seq[AggregateExpression] = {
    a.aggregateExpressions.flatMap(_.collect { case ae: AggregateExpression => ae })
  }

  /**
   * Rewrites `AVG` into `SUM` / `COUNT`, mirroring `Average.evaluateExpression`, so that the rest
   * of this rule only has to special-case `Sum` and `Count` when deciding what is pushable and
   * how to recombine pushed-down partial results.
   */
  private def rewriteAverage(agg: Aggregate): Aggregate = {
    if (collectAggregateExprs(agg).exists(_.aggregateFunction.isInstanceOf[Average])) {
      val newAggregateExpressions = agg.aggregateExpressions.map { expr =>
        expr.transformUp {
          case AggregateExpression(avg @ Average(e, evalMode), Complete, false, None, _)
              if e.references.nonEmpty =>
            val sum = Sum(e, NumericEvalContext(evalMode)).toAggregateExpression()
            val count = Count(e).toAggregateExpression()
            avg.evaluateExpression.transform {
              case a: Attribute if a.semanticEquals(avg.sum) => sum.cast(avg.sum.dataType)
              case a: Attribute if a.semanticEquals(avg.count) => count.cast(avg.count.dataType)
            }
        }.asInstanceOf[NamedExpression]
      }
      agg.copy(aggregateExpressions = newAggregateExpressions)
    } else {
      agg
    }
  }

  private def pullOutJoinKeys(
      joinKeys: Seq[Expression]): (Seq[Attribute], Seq[NamedExpression]) = {
    val complexJoinKeys = new ArrayBuffer[NamedExpression]()
    val newJoinKeys = joinKeys.map {
      case a: Attribute => a
      case o =>
        val ne = Alias(o, s"_pullout_${o.references.map(_.name).mkString("_")}")()
        complexJoinKeys += ne
        ne.toAttribute
    }
    (newJoinKeys, complexJoinKeys.toSeq)
  }

  private def partialAggregate(
      groupingExps: Seq[Expression],
      aggregateExps: Seq[NamedExpression],
      child: LogicalPlan): Aggregate = {
    Aggregate(groupingExps, aggregateExps, child, hint = Some(PartialAggregateHint))
  }

  private def constructPartialAgg(
      joinKeys: Seq[Attribute],
      groupExps: Seq[NamedExpression],
      aliasMap: Map[Expression, Alias],
      rowCnt: Alias,
      plan: LogicalPlan): Aggregate = {
    val partialGroupingExps = ExpressionSet(joinKeys ++ groupExps).toSeq
    val partialAggExps = joinKeys ++ groupExps ++ (aliasMap.values.toSeq :+ rowCnt)
    partialAggregate(partialGroupingExps, deduplicateNamedExpressions(partialAggExps), plan)
  }

  private def pushDistinctThroughJoin(join: Join): Join = {
    val pushLeftHasBenefit = pushPartialAggHasBenefit(join.left.output, join.left)
    val pushRightHasBenefit = pushPartialAggHasBenefit(join.right.output, join.right)
    if (pushLeftHasBenefit || pushRightHasBenefit) {
      val newLeft =
        if (pushLeftHasBenefit) partialAggregate(join.left.output, join.left.output, join.left)
        else join.left
      val newRight =
        if (pushRightHasBenefit) partialAggregate(join.right.output, join.right.output, join.right)
        else join.right
      join.copy(left = newLeft, right = newRight)
    } else {
      join
    }
  }

  private def pushAggThroughJoin(
      agg: Aggregate,
      projectList: Seq[NamedExpression],
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      join: Join): LogicalPlan = {
    val rewrittenAgg = rewriteAverage(agg)
    val aggregateExpressions = collectAggregateExprs(rewrittenAgg)
    val joinConditionRefs = join.condition.map(_.references.toSeq).getOrElse(Nil)
    val (leftProjectList, rightProjectList, remainingProjectList) =
      split(deduplicateNamedExpressions(joinConditionRefs ++ projectList), join.left, join.right)

    val pushedLeftProject = Project(leftProjectList, join.left)
    val pushedRightProject = Project(rightProjectList, join.right)
    val hasGrouping = rewrittenAgg.groupingExpressions.nonEmpty
    val allPushable = aggregateExpressions.forall { e =>
      (pushableAggExp(e) || (hasGrouping && pushableCountExp(e))) &&
        (canEvaluate(e, pushedLeftProject) || canEvaluate(e, pushedRightProject))
    }

    if (remainingProjectList.nonEmpty || !allPushable) {
      return agg
    }

    val (leftGroupExps, rightGroupExps, _) =
      split(rewrittenAgg.groupingExpressions.map(_.asInstanceOf[Attribute]),
        pushedLeftProject, pushedRightProject)
    // Resolve grouping attributes through `projectList` back to the underlying attributes of
    // `join.left` / `join.right` before consulting column stats: `ProjectEstimation` does not
    // propagate `ColumnStat` across complex alias expressions (such as those extracted by
    // `PullOutGroupingExpressions`), whereas a deterministic function of a column can have at
    // most as many distinct values as the column itself.
    val leftGroupSet = AttributeSet(leftGroupExps)
    val rightGroupSet = AttributeSet(rightGroupExps)
    val leftUnderlyingGroupExps =
      leftProjectList.filter(ne => leftGroupSet.contains(ne.toAttribute))
    val rightUnderlyingGroupExps =
      rightProjectList.filter(ne => rightGroupSet.contains(ne.toAttribute))
    val pushLeftHasBenefit = pushPartialAggHasBenefit(
      AttributeSet(leftKeys ++ leftUnderlyingGroupExps).toSeq, join.left, leftKeys)
    val pushRightHasBenefit = pushPartialAggHasBenefit(
      AttributeSet(rightKeys ++ rightUnderlyingGroupExps).toSeq, join.right, rightKeys)

    if (!pushLeftHasBenefit && !pushRightHasBenefit) {
      return agg
    }

    // Push a companion COUNT(child) alongside every non-ANSI decimal SUM(child):
    // `replaceAliasName` needs it to tell "this partial group overflowed" apart from "this
    // partial group had no rows" (see its comment). AVG's rewrite above already pushes a COUNT
    // of the same child for its own division, so this is a no-op there; it only adds anything
    // new for a bare SUM.
    val decimalSumChildCounts: Seq[AggregateExpression] = aggregateExpressions.collect {
      case ae @ AggregateExpression(Sum(child, evalContext), Complete, false, None, _)
          if ae.dataType.isInstanceOf[DecimalType] && evalContext.evalMode != EvalMode.ANSI =>
        Count(child).toAggregateExpression()
    }
    val (leftAliasMap, rightAliasMap) = splitAggregateExpressions(
      aggregateExpressions ++ decimalSumChildCounts, pushedLeftProject, pushedRightProject)
    val (newLeftJoinKeys, complexLeftJoinKeys) = pullOutJoinKeys(leftKeys)
    val (newRightJoinKeys, complexRightJoinKeys) = pullOutJoinKeys(rightKeys)
    val pullOutedLeft = pushedLeftProject.copy(
      projectList = deduplicateNamedExpressions(leftProjectList ++ complexLeftJoinKeys))
    val pullOutedRight = pushedRightProject.copy(
      projectList = deduplicateNamedExpressions(rightProjectList ++ complexRightJoinKeys))
    val newCond = newLeftJoinKeys.zip(newRightJoinKeys)
      .map { case (l, r) => EqualTo(l, r): Expression }.reduceLeftOption(And)

    val cntExp = Count(Seq(Literal(1))).toAggregateExpression()
    val leftCnt = if (pushLeftHasBenefit) Some(Alias(cntExp, "cnt")()) else None
    val rightCnt = if (pushRightHasBenefit) Some(Alias(cntExp, "cnt")()) else None
    val leftCntAttr = leftCnt.map(_.toAttribute)
    val rightCntAttr = rightCnt.map(_.toAttribute)

    val newLeft = leftCnt.map(constructPartialAgg(
      newLeftJoinKeys, leftGroupExps, leftAliasMap, _, pullOutedLeft)).getOrElse(pullOutedLeft)
    val newRight = rightCnt.map(constructPartialAgg(
      newRightJoinKeys, rightGroupExps, rightAliasMap, _, pullOutedRight)).getOrElse(pullOutedRight)
    val newJoin = join.copy(left = newLeft, right = newRight, condition = newCond)

    val bothSideCntMultiplier: Option[Expression] =
      (leftCntAttr ++ rightCntAttr).reduceLeftOption[Expression](_ * _)

    val newAggregateExps = rewrittenAgg.aggregateExpressions
      .map(replaceAliasName(leftAliasMap, pushLeftHasBenefit, rightCntAttr))
      .map(replaceAliasName(rightAliasMap, pushRightHasBenefit, leftCntAttr))
      .map { expr =>
        expr.transformUp {
          case Count(Seq(IntegerLiteral(1))) =>
            Sum(bothSideCntMultiplier.getOrElse(Literal(1L)), defaultEvalContext)
          case ae @ AggregateExpression(e @ Sum(v, evalContext), Complete, false, None, _)
              if e.references.isEmpty =>
            val resultType = e.dataType
            val multiply = bothSideCntMultiplier
              .map(m => v.cast(resultType) * m.cast(resultType)).getOrElse(v)
            val newChild = resultType match {
              case decType: DecimalType =>
                CheckOverflow(multiply, decType, evalContext.evalMode != EvalMode.ANSI)
              case _ =>
                multiply
            }
            val newSum = ae.copy(aggregateFunction = Sum(newChild, evalContext))
            coerceSumResultType(newSum, resultType, evalContext)
        }.asInstanceOf[NamedExpression]
      }

    // The adaptive-skip machinery that upstream's existing `HashAggregateExec` already applies to
    // a no-shuffle `Complete`-mode aggregate makes a dedicated FinalAggregate node unnecessary:
    // when the pushed-down partial aggregation did not reduce cardinality, the final aggregate
    // below simply falls back to row-by-row hashing on its own.
    val newAgg = rewrittenAgg.copy(aggregateExpressions = newAggregateExps, child = newJoin)
    ResolveTimeZone(SimplifyCasts(CollapseProject(ColumnPruning(newAgg))))
  }

  def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.partialAggregationOptimizationEnabled) {
      return plan
    }
    plan.transformWithPruning(_.containsAllPatterns(AGGREGATE, JOIN), ruleId) {
      // A join with an Aggregate child is either already the result of a previous application of
      // this rule, or one whose own grouping already caps how much further pushing a partial
      // aggregation below it could reduce; either way, leave it alone.
      case agg @ Aggregate(_, _, JoinWithOptionalProject(_, j), _)
          if j.children.exists(_.isInstanceOf[Aggregate]) => agg

      case agg @ Aggregate(_, aggExps, JoinWithOptionalProject(projectListOpt,
        j @ Join(_, _, Inner | LeftOuter | RightOuter | FullOuter | Cross, _, _)), _)
          if !isPartial(agg) && aggExps.forall(_.deterministic) &&
            collectAggregateExprs(agg).forall(_.isDistinct) && supportedJoin(j) =>
        val newChild = pushDistinctThroughJoin(j)
        agg.copy(child = projectListOpt.map(Project(_, newChild)).getOrElse(newChild))

      case agg @ Aggregate(groupExps, aggExps, JoinWithOptionalProject(projectListOpt,
        j @ ExtractEquiJoinKeys(Inner, leftKeys, rightKeys, None, _, _, _, _)), _)
          if !isPartial(agg) && groupExps.forall(_.isInstanceOf[Attribute]) &&
            leftKeys.nonEmpty &&
            aggExps.forall(e => e.deterministic && isSimpleExpression(e)) &&
            projectListOpt.forall(_.forall(_.deterministic)) &&
            collectAggregateExprs(agg).forall(e => pushableAggExp(e) || pushableCountExp(e)) &&
            supportedJoin(j) =>
        pushAggThroughJoin(agg, projectListOpt.getOrElse(j.output), leftKeys, rightKeys, j)
    }
  }
}
