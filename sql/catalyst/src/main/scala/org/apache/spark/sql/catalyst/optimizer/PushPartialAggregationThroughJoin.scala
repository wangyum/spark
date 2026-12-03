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
import org.apache.spark.sql.types.{DecimalType, LongType, NumericType}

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
 * exact original aggregate result (e.g. `sum(c)` becomes `sum(_pushed_sum * cnt)`) on top of the
 * shrunk join. Whether pushing down is actually introduced is gated by
 * `pushPartialAggHasBenefit`, a CBO row-count estimate: without collected statistics the estimate
 * defaults to no reduction, so the rule is a no-op by default even when enabled.
 */
object PushPartialAggregationThroughJoin extends Rule[LogicalPlan]
  with JoinSelectionHelper
  with PartialAggregationSupport {

  private def isPartial(plan: LogicalPlan): Boolean = plan match {
    case a: Aggregate => a.hint.contains(PartialAggregateHint)
    case _ => false
  }

  /**
   * Matches a [[Join]], optionally wrapped in a [[Project]], as a single shape so the `apply`
   * cases below don't need a separate branch for each.
   *
   * Returns:
   *  - `projectList`: the projection expressions above the join (`projectList` if wrapped in
   *    [[Project]], or `join.output` otherwise);
   *  - `join`: the matched [[Join]];
   *  - `wrap`: a constructor that places a replacement join under the same optional [[Project]].
   */
  private object JoinWithOptionalProject {
    def unapply(
        plan: LogicalPlan): Option[(Seq[NamedExpression], Join, LogicalPlan => LogicalPlan)] = {
      plan match {
        case j: Join => Some((j.output, j, identity))
        case Project(projectList, j: Join) => Some((projectList, j, Project(projectList, _)))
        case _ => None
      }
    }
  }

  // A broadcast hash join already avoids a shuffle on the build side, and a partial aggregation
  // only helps there when the join would expand rows by more than 2x.
  private def supportedJoin(join: Join): Boolean = {
    !(canPlanAsBroadcastHashJoin(join, conf) &&
      join.stats.rowCount.exists { joinCnt =>
        join.children.map(_.stats.rowCount).max.exists(maxCnt => joinCnt <= maxCnt * 2)
      })
  }

  private def canEvaluateOnly(expr: Expression, plan: LogicalPlan): Boolean =
    expr.references.nonEmpty && canEvaluate(expr, plan)

  private def splitByChild(
      expressions: Seq[NamedExpression],
      left: LogicalPlan,
      right: LogicalPlan): (Seq[NamedExpression], Seq[NamedExpression], Seq[NamedExpression]) = {
    val (leftExprs, rest) = expressions.partition(canEvaluateOnly(_, left))
    val (rightExprs, remainingExps) = rest.partition(canEvaluateOnly(_, right))
    (leftExprs, rightExprs, remainingExps)
  }

  private def buildPushedAliasMap(aggExps: Seq[AggregateExpression]): Map[Expression, Alias] = {
    aggExps.distinctBy(_.aggregateFunction.canonicalized).map { a =>
      val name = s"_pushed_${a.aggregateFunction.prettyName}"
      a.aggregateFunction.canonicalized -> Alias(a, name)()
    }.toMap
  }

  private def splitAggregateExpressions(
      aggExps: Seq[AggregateExpression],
      left: LogicalPlan,
      right: LogicalPlan): (Map[Expression, Alias], Map[Expression, Alias]) = {
    val (leftAggExprs, rest) = aggExps.partition(canEvaluateOnly(_, left))
    val rightAggExprs = rest.filter(canEvaluateOnly(_, right))
    (buildPushedAliasMap(leftAggExprs), buildPushedAliasMap(rightAggExprs))
  }

  private def defaultEvalContext: NumericEvalContext = NumericEvalContext.fromSQLConf(conf)

  /**
   * Encapsulates the pushdown context for one side of the join, including its alias map,
   * whether the partial aggregate was pushed down, and the other side's row multiplier.
   */
  private case class PushedSide(
      aliasMap: Map[Expression, Alias],
      hasBenefit: Boolean,
      otherSideCnt: Option[Attribute]) {
    def contains(e: Expression): Boolean = aliasMap.contains(e)
  }

  /**
   * Guards against non-ANSI decimal overflow being swallowed when re-aggregating partial results.
   *
   * Outside ANSI mode, both the pushed partial SUM (via CheckOverflowInSum) and the row-count
   * Multiply return a plain SQL NULL on overflow, indistinguishable to the outer SUM from "this
   * partial group / input row had no value". Re-summing it with a fresh SUM would silently treat
   * an overflowed contribution as zero instead of propagating the overflow. Check
   * `isGenuinelyNonEmpty` (via the companion COUNT when pushed down, or `!child.isNull` when not)
   * against `IsNull(newChild)` so any partial or multiplication overflow forces the final result
   * to NULL.
   */
  private def guardNonAnsiDecimalOverflow(
      originalChild: Expression,
      newChild: Expression,
      reaggregatedSum: Expression,
      decType: DecimalType,
      side: PushedSide,
      evalContext: NumericEvalContext): Expression = {
    if ((side.hasBenefit || side.otherSideCnt.isDefined) &&
        evalContext.evalMode != EvalMode.ANSI) {
      val isGenuinelyNonEmpty = if (side.hasBenefit) {
        val companionCount = side.aliasMap(Count(originalChild).canonicalized).toAttribute
        Not(EqualTo(companionCount, Literal(0L)))
      } else {
        Not(IsNull(originalChild))
      }
      val partialOverflowed = And(isGenuinelyNonEmpty, IsNull(newChild))
      If(Max(partialOverflowed).toAggregateExpression(), Literal(null, decType), reaggregatedSum)
    } else {
      reaggregatedSum
    }
  }

  /**
   * Re-aggregates a pushed-down SUM from either side of the join, scaling by the other side's row
   * count and applying decimal overflow guards when needed.
   */
  private def reaggregateSum(
      sum: Sum,
      side: PushedSide): Expression = {
    val resultType = sum.dataType
    val countType =
      if (resultType.isInstanceOf[DecimalType]) DecimalType.LongDecimal else resultType
    val sumChild: Expression =
      if (side.hasBenefit) side.aliasMap(sum.canonicalized).toAttribute else sum.child
    val newChild = side.otherSideCnt
      .map(c => Multiply(sumChild.cast(resultType), c.cast(countType), sum.evalContext))
      .getOrElse(sumChild)
    val newSum = Sum.coerceSumResultType(
      Sum(newChild, sum.evalContext).toAggregateExpression(), resultType, sum.evalContext)
    resultType match {
      case decType: DecimalType =>
        guardNonAnsiDecimalOverflow(
          sum.child, newChild, newSum, decType, side, sum.evalContext)
      case _ => newSum
    }
  }

  /**
   * Re-aggregates a pushed-down COUNT from either side of the join. When a side was not pushed
   * down, normalizes the count to a 0/1 indicator before applying the other side's row multiplier.
   */
  private def reaggregateCount(
      count: Count,
      side: PushedSide): Expression = {
    val child: Expression = if (side.hasBenefit) {
      side.aliasMap(count.canonicalized).toAttribute
    } else {
      If(count.children.map(IsNull).reduce(Or), Literal(0L, LongType), Literal(1L, LongType))
    }
    val newChild = side.otherSideCnt.map(Multiply(child, _, defaultEvalContext)).getOrElse(child)
    Sum(newChild, defaultEvalContext)
  }

  /**
   * Returns the pushed-down partial attribute for an expression when the corresponding side
   * was pushed down.
   */
  private def pushedChildAttribute(
      e: Expression,
      leftSide: PushedSide,
      rightSide: PushedSide): Option[Attribute] = {
    if (leftSide.hasBenefit && leftSide.contains(e.canonicalized)) {
      Some(leftSide.aliasMap(e.canonicalized).toAttribute)
    } else if (rightSide.hasBenefit && rightSide.contains(e.canonicalized)) {
      Some(rightSide.aliasMap(e.canonicalized).toAttribute)
    } else {
      None
    }
  }

  /**
   * Re-aggregates aggregate expressions in a single pass across both sides of the join:
   *  - expressions belonging to the left or right pushed side are re-aggregated via their side;
   *  - leaf aggregate expressions without table references (e.g. `COUNT(1)` or `SUM(literal)`)
   *    are scaled by the combined row multiplier from both sides.
   */
  private def reaggregateExpressions(
      aggregateExpressions: Seq[NamedExpression],
      leftSide: PushedSide,
      rightSide: PushedSide,
      bothSideMultiplier: Option[Expression]): Seq[NamedExpression] = {
    aggregateExpressions.map { expr =>
      expr.mapChildren(_.transformUp {
        case ae @ AggregateExpression(s: Sum, Complete, false, None, _) =>
          if (leftSide.contains(s.canonicalized)) {
            reaggregateSum(s, leftSide)
          } else if (rightSide.contains(s.canonicalized)) {
            reaggregateSum(s, rightSide)
          } else if (s.references.isEmpty) {
            val resultType = s.dataType
            val multiply = bothSideMultiplier
              .map(m => s.child.cast(resultType) * m.cast(resultType)).getOrElse(s.child)
            val newChild = resultType match {
              case decType: DecimalType =>
                CheckOverflow(multiply, decType, s.evalContext.evalMode != EvalMode.ANSI)
              case _ => multiply
            }
            val newSum = ae.copy(aggregateFunction = Sum(newChild, s.evalContext))
            Sum.coerceSumResultType(newSum, resultType, s.evalContext)
          } else {
            ae
          }

        case e: Count if leftSide.contains(e.canonicalized) =>
          reaggregateCount(e, leftSide)

        case e: Count if rightSide.contains(e.canonicalized) =>
          reaggregateCount(e, rightSide)

        case Count(Seq(IntegerLiteral(1))) =>
          Sum(bothSideMultiplier.getOrElse(Literal(1L)), defaultEvalContext)

        case e @ (_: Min | _: Max | _: First | _: Last) =>
          pushedChildAttribute(e, leftSide, rightSide)
            .map(attr => e.withNewChildren(Seq(attr)))
            .getOrElse(e)
      }).asInstanceOf[NamedExpression]
    }
  }

  private def deduplicateNamedExpressions(
      aggregateExpressions: Seq[NamedExpression]): Seq[NamedExpression] = {
    ExpressionSet(aggregateExpressions).toSeq.map(_.asInstanceOf[NamedExpression])
  }

  private def collectAggregates(a: Aggregate): Seq[AggregateExpression] = {
    a.aggregateExpressions.flatMap(_.collect { case ae: AggregateExpression => ae })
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

  /**
   * Rewrites `AVG` into `SUM` / `COUNT`, mirroring `Average.evaluateExpression`, so that the rest
   * of this rule only has to special-case `Sum` and `Count` when deciding what is pushable and
   * how to recombine pushed-down partial results.
   */
  private def rewriteAverage(agg: Aggregate): Aggregate = {
    if (collectAggregates(agg).exists(_.aggregateFunction.isInstanceOf[Average])) {
      val newAggregateExpressions = agg.aggregateExpressions.map { expr =>
        expr.transformUp {
          case AggregateExpression(avg @ Average(e, _), Complete, false, None, _)
              if e.references.nonEmpty =>
            avg.splitToSumAndCount(isDistinct = false)
        }.asInstanceOf[NamedExpression]
      }
      agg.copy(aggregateExpressions = newAggregateExpressions)
    } else {
      agg
    }
  }

  private def pullOutJoinKeys(
      side: String,
      joinKeys: Seq[Expression]): (Seq[Attribute], Seq[NamedExpression]) = {
    val complexJoinKeys = new ArrayBuffer[NamedExpression]()
    val newJoinKeys = joinKeys.map {
      case a: Attribute => a
      case o =>
        val ne = Alias(o, s"_pullout_$side")()
        complexJoinKeys += ne
        ne.toAttribute
    }
    (newJoinKeys, complexJoinKeys.toSeq)
  }

  private def constructPartialAgg(
      joinKeys: Seq[Attribute],
      groupingExps: Seq[NamedExpression],
      aliasMap: Map[Expression, Alias],
      rowCnt: Alias,
      plan: LogicalPlan): Aggregate = {
    val partialGroupingExps = ExpressionSet(joinKeys ++ groupingExps).toSeq
    val partialAggExps = joinKeys ++ groupingExps ++ (aliasMap.values.toSeq :+ rowCnt)
    partialAggregate(partialGroupingExps, deduplicateNamedExpressions(partialAggExps), plan)
  }

  private def pushAggThroughJoin(
      agg: Aggregate,
      projectList: Seq[NamedExpression],
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      join: Join): LogicalPlan = {
    val rewrittenAgg = rewriteAverage(agg)
    val aggregateExpressions = collectAggregates(rewrittenAgg)
    val joinConditionRefs = join.condition.map(_.references.toSeq).getOrElse(Nil)
    val (leftProjectList, rightProjectList, remainingProjectList) =
      splitByChild(
        deduplicateNamedExpressions(joinConditionRefs ++ projectList), join.left, join.right)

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

    val (leftGroupingExps, rightGroupingExps, _) =
      splitByChild(rewrittenAgg.groupingExpressions.map(_.asInstanceOf[Attribute]),
        pushedLeftProject, pushedRightProject)
    // Resolve grouping attributes through `projectList` back to the underlying attributes of
    // `join.left` / `join.right` before consulting column stats: `ProjectEstimation` does not
    // propagate `ColumnStat` across complex alias expressions (such as those extracted by
    // `PullOutGroupingExpressions`), whereas a deterministic function of a column can have at
    // most as many distinct values as the column itself.
    val leftGroupSet = AttributeSet(leftGroupingExps)
    val rightGroupSet = AttributeSet(rightGroupingExps)
    val leftUnderlyingGroupingExps =
      leftProjectList.filter(ne => leftGroupSet.contains(ne.toAttribute))
    val rightUnderlyingGroupingExps =
      rightProjectList.filter(ne => rightGroupSet.contains(ne.toAttribute))
    val pushLeftHasBenefit = pushPartialAggHasBenefit(
      AttributeSet(leftKeys ++ leftUnderlyingGroupingExps).toSeq, join.left, leftKeys)
    val pushRightHasBenefit = pushPartialAggHasBenefit(
      AttributeSet(rightKeys ++ rightUnderlyingGroupingExps).toSeq, join.right, rightKeys)

    if (!pushLeftHasBenefit && !pushRightHasBenefit) {
      return agg
    }

    // Push a companion COUNT(child) alongside every non-ANSI decimal SUM(child):
    // `guardNonAnsiDecimalOverflow` needs it to tell "this partial group overflowed" apart from
    // "this partial group had no rows" (see its comment). AVG's rewrite above already pushes a
    // COUNT of the same child for its own division, so this is a no-op there; it only adds
    // anything new for a bare SUM.
    val decimalSumChildCounts: Seq[AggregateExpression] = aggregateExpressions.collect {
      case ae @ AggregateExpression(Sum(child, evalContext), Complete, false, None, _)
          if ae.dataType.isInstanceOf[DecimalType] && evalContext.evalMode != EvalMode.ANSI =>
        Count(child).toAggregateExpression()
    }
    val (leftAliasMap, rightAliasMap) = splitAggregateExpressions(
      aggregateExpressions ++ decimalSumChildCounts, pushedLeftProject, pushedRightProject)
    val (newLeftJoinKeys, complexLeftJoinKeys) = pullOutJoinKeys("left", leftKeys)
    val (newRightJoinKeys, complexRightJoinKeys) = pullOutJoinKeys("right", rightKeys)
    val pulledOutLeft = pushedLeftProject.copy(
      projectList = deduplicateNamedExpressions(leftProjectList ++ complexLeftJoinKeys))
    val pulledOutRight = pushedRightProject.copy(
      projectList = deduplicateNamedExpressions(rightProjectList ++ complexRightJoinKeys))
    val newCond = newLeftJoinKeys.zip(newRightJoinKeys)
      .map { case (l, r) => EqualTo(l, r): Expression }.reduceLeftOption(And)

    val cntExp = Count(Seq(Literal(1))).toAggregateExpression()
    val leftCnt = if (pushLeftHasBenefit) Some(Alias(cntExp, "cnt")()) else None
    val rightCnt = if (pushRightHasBenefit) Some(Alias(cntExp, "cnt")()) else None
    val leftCntAttr = leftCnt.map(_.toAttribute)
    val rightCntAttr = rightCnt.map(_.toAttribute)

    val newLeft = leftCnt.map(constructPartialAgg(
      newLeftJoinKeys, leftGroupingExps, leftAliasMap, _, pulledOutLeft))
      .getOrElse(pulledOutLeft)
    val newRight = rightCnt.map(constructPartialAgg(
      newRightJoinKeys, rightGroupingExps, rightAliasMap, _, pulledOutRight))
      .getOrElse(pulledOutRight)
    val newJoin = join.copy(left = newLeft, right = newRight, condition = newCond)

    val bothSidesRowMultiplier: Option[Expression] =
      (leftCntAttr ++ rightCntAttr).reduceLeftOption[Expression](_ * _)

    val leftSide = PushedSide(leftAliasMap, pushLeftHasBenefit, rightCntAttr)
    val rightSide = PushedSide(rightAliasMap, pushRightHasBenefit, leftCntAttr)
    val newAggregateExps = reaggregateExpressions(
      rewrittenAgg.aggregateExpressions, leftSide, rightSide, bothSidesRowMultiplier)

    // The adaptive-skip machinery that upstream's existing `HashAggregateExec` already applies to
    // a no-shuffle `Complete`-mode aggregate makes a dedicated FinalAggregate node unnecessary:
    // when the pushed-down partial aggregation did not reduce cardinality, the final aggregate
    // below simply falls back to row-by-row hashing on its own.
    val newAgg = rewrittenAgg.copy(aggregateExpressions = newAggregateExps, child = newJoin)
    ResolveTimeZone(SimplifyCasts(CollapseProject(ColumnPruning(newAgg))))
  }

  private def deduplicateJoinChildren(join: Join): Join = {
    val newLeft = tryPartialDeduplicate(join.left).getOrElse(join.left)
    val newRight = tryPartialDeduplicate(join.right).getOrElse(join.right)
    join.copy(left = newLeft, right = newRight)
  }

  private def tryPushDistinct(
      agg: Aggregate,
      join: Join,
      wrap: LogicalPlan => LogicalPlan): Option[LogicalPlan] = {
    join.joinType match {
      case Inner | LeftOuter | RightOuter | FullOuter | Cross
          if collectAggregates(agg).forall(_.isDistinct) =>
        Some(agg.copy(child = wrap(deduplicateJoinChildren(join))))
      case _ => None
    }
  }

  private def tryPushAggThroughJoin(
      agg: Aggregate,
      join: Join,
      projectList: Seq[NamedExpression]): Option[LogicalPlan] = {
    join match {
      case ExtractEquiJoinKeys(Inner, leftKeys, rightKeys, None, _, _, _, _)
          if leftKeys.nonEmpty &&
            agg.groupingExpressions.forall(_.isInstanceOf[Attribute]) &&
            agg.aggregateExpressions.forall(isSimpleExpression) &&
            collectAggregates(agg).forall(e => pushableAggExp(e) || pushableCountExp(e)) =>
        Some(pushAggThroughJoin(agg, projectList, leftKeys, rightKeys, join))
      case _ => None
    }
  }

  def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.partialAggregationOptimizationEnabled) {
      return plan
    }
    plan.transformWithPruning(_.containsAllPatterns(AGGREGATE, JOIN), ruleId) {
      // A join with an Aggregate child is either already the result of a previous application of
      // this rule, or one whose own grouping already caps how much further pushing a partial
      // aggregation below it could reduce; either way, leave it alone.
      case agg @ Aggregate(_, aggExps, JoinWithOptionalProject(projectList, j, wrap), _)
          if !isPartial(agg) && !j.children.exists(_.isInstanceOf[Aggregate]) &&
            supportedJoin(j) && aggExps.forall(_.deterministic) &&
            projectList.forall(_.deterministic) =>
        tryPushDistinct(agg, j, wrap)
          .orElse(tryPushAggThroughJoin(agg, j, projectList))
          .getOrElse(agg)
    }
  }
}
