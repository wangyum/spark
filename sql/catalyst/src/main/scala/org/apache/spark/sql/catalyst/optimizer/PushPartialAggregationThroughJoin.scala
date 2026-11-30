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

  def pushPartialAggHasBenefit(groupingExps: Seq[Expression], plan: LogicalPlan): Boolean = {
    val originRowCount = plan.stats.rowCount
    val ratio = if (originRowCount.nonEmpty && originRowCount.get > 0) {
      // The combined distinct count of all grouping columns can only be estimated by
      // multiplying each column's own distinct count (see AggregateEstimation), which assumes
      // the columns are independent. That systematically overestimates -- and so makes this
      // ratio look worse than reality for -- correlated columns, e.g. a dimension table's
      // natural key alongside a derived attribute. Taking the single column that reduces the
      // least avoids that bias: if even the best-reducing column alone doesn't shrink the row
      // count enough, grouping by it together with any other columns can only shrink it
      // further still, never less.
      groupingExps.map {
        case a: Attribute =>
          plan.stats.attributeStats.get(a).flatMap { columnStat =>
            columnStat.distinctCount.map { distinctCount =>
              val adjusted =
                if (columnStat.nullCount.exists(_ > 0)) distinctCount + 1 else distinctCount
              adjusted.toDouble / originRowCount.get.toDouble
            }
          }.getOrElse(1.0)
        case _ => 1.0
      }.maxOption.getOrElse(0.0)
    } else {
      1.0
    }
    ratio <= conf.partialAggregationOptimizationBenefitRatio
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

  private def canEvaluateOnOneSide(
      expr: Expression,
      leftNamedExpressions: Seq[NamedExpression],
      rightNamedExpressions: Seq[NamedExpression]): Boolean = {
    expr.references.subsetOf(AttributeSet(leftNamedExpressions.map(_.toAttribute))) ||
      expr.references.subsetOf(AttributeSet(rightNamedExpressions.map(_.toAttribute)))
  }

  private def split(
      expressions: Seq[NamedExpression],
      left: LogicalPlan,
      right: LogicalPlan): (Seq[NamedExpression], Seq[NamedExpression], Seq[NamedExpression]) = {
    val (leftExprs, rest) = expressions.partition(canEvaluateOnly(_, left))
    val (rightExprs, remainingExps) = rest.partition(canEvaluateOnly(_, right))
    (leftExprs, rightExprs, remainingExps)
  }

  private def toExpressionMap(aggExps: Seq[AggregateExpression]): Map[Expression, Alias] = {
    aggExps.map { a =>
      val name =
        s"_pushed_${a.aggregateFunction.prettyName}_${a.references.map(_.name).mkString("_")}"
      a.aggregateFunction.canonicalized -> Alias(a, name)()
    }.toMap
  }

  private def splitAggregateExpressions(
      aggExps: Seq[AggregateExpression],
      left: LogicalPlan,
      right: LogicalPlan): (Map[Expression, Alias], Map[Expression, Alias], Seq[AggregateExpression]) = {
    val (leftAggExprs, rest) = aggExps.partition(canEvaluateOnly(_, left))
    val (rightAggExprs, remainingAggExps) = rest.partition(canEvaluateOnly(_, right))
    (toExpressionMap(leftAggExprs), toExpressionMap(rightAggExprs), remainingAggExps)
  }

  private def defaultEvalContext: NumericEvalContext = NumericEvalContext.fromSQLConf(conf)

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
      case AggregateExpression(e @ Sum(child, evalContext, dt), Complete, false, None, _)
          if aliasMap.contains(e.canonicalized) =>
        val resultType = e.dataType
        // A Long row-count multiplier can overflow a narrow/high-scale decimal result type, so
        // route it through the overflow-safe LongDecimal first; a non-decimal result type (e.g.
        // DoubleType from AVG's pushed-down SUM) can safely take the cast directly.
        val countType = if (resultType.isInstanceOf[DecimalType]) DecimalType.LongDecimal else resultType
        val sumChild: Expression =
          if (hasBenefit) aliasMap(e.canonicalized).toAttribute else child
        val newChild = otherSideCnt
          .map(c => Multiply(sumChild.cast(resultType), c.cast(countType), evalContext))
          .getOrElse(sumChild)
        val newSum = Sum(newChild, evalContext, Some(dt.getOrElse(resultType))).toAggregateExpression()
        resultType match {
          case decType: DecimalType if hasBenefit =>
            // The pushed partial SUM already ran its own overflow check (CheckOverflowInSum) and
            // may have evaluated to a plain SQL NULL, indistinguishable at this point from "this
            // partial group had no rows". Re-summing it with a fresh SUM would then silently treat
            // an overflowed partial as a zero contribution instead of propagating the overflow.
            // The pushed COUNT of the same child (always present: injected alongside a bare SUM in
            // `pushAggThroughJoin`, or already pushed by `rewriteAverage` for AVG) tells the two
            // apart, so a partial is only "overflowed" when its count is nonzero but its sum isn't.
            val pushedSumAttr = aliasMap(e.canonicalized).toAttribute
            val pushedCountAttr = aliasMap(Count(child).canonicalized).toAttribute
            val partialOverflowed =
              And(Not(EqualTo(pushedCountAttr, Literal(0L))), IsNull(pushedSumAttr))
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
        Sum(newChild, defaultEvalContext, Some(e.dataType))
      case e: Min if hasBenefit && aliasMap.contains(e.canonicalized) =>
        e.copy(child = aliasMap(e.canonicalized).toAttribute)
      case e: Max if hasBenefit && aliasMap.contains(e.canonicalized) =>
        e.copy(child = aliasMap(e.canonicalized).toAttribute)
      case e: First if hasBenefit && aliasMap.contains(e.canonicalized) =>
        e.copy(child = aliasMap(e.canonicalized).toAttribute)
      case e: Last if hasBenefit && aliasMap.contains(e.canonicalized) =>
        e.copy(child = aliasMap(e.canonicalized).toAttribute)
    }).asInstanceOf[NamedExpression]
  }

  private def pushableAggExp(ae: AggregateExpression): Boolean = ae match {
    case AggregateExpression(Sum(e, _, _), Complete, false, None, _) =>
      e.dataType.isInstanceOf[NumericType]
    case AggregateExpression(_: Min, Complete, false, None, _) => true
    case AggregateExpression(_: Max, Complete, false, None, _) => true
    case AggregateExpression(_: First, Complete, false, None, _) => true
    case AggregateExpression(_: Last, Complete, false, None, _) => true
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
            val evalContext = NumericEvalContext(evalMode)
            val sum = Sum(e, evalContext, Some(avg.sumDataType)).toAggregateExpression()
            val count = Count(e).toAggregateExpression()
            Average.divideSumByCount(
              sum, count, e.dataType, avg.dataType, evalMode, avg.getContextOrNull())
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
      remainingExps: Seq[NamedExpression],
      aliasMap: Map[Expression, Alias],
      rowCnt: Alias,
      plan: LogicalPlan): Aggregate = {
    val partialGroupingExps = ExpressionSet(joinKeys ++ groupExps).toSeq
    val partialAggExps = joinKeys ++ groupExps ++ remainingExps ++ (aliasMap.values.toSeq :+ rowCnt)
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

    val allPushable = (rewrittenAgg.groupingExpressions.nonEmpty &&
      aggregateExpressions.forall(e => (pushableAggExp(e) || pushableCountExp(e)) &&
        canEvaluateOnOneSide(e, leftProjectList, rightProjectList))) ||
      (rewrittenAgg.groupingExpressions.isEmpty &&
        aggregateExpressions.forall(e => pushableAggExp(e) &&
          canEvaluateOnOneSide(e, leftProjectList, rightProjectList)))

    if (remainingProjectList.nonEmpty || !allPushable) {
      return agg
    }

    val pushedLeftProject = Project(leftProjectList, join.left)
    val pushedRightProject = Project(rightProjectList, join.right)
    val (leftGroupExps, rightGroupExps, _) =
      split(rewrittenAgg.groupingExpressions.map(_.asInstanceOf[Attribute]),
        pushedLeftProject, pushedRightProject)
    val pushLeftHasBenefit = pushPartialAggHasBenefit(
      AttributeSet(leftKeys ++ leftGroupExps).toSeq, pushedLeftProject)
    val pushRightHasBenefit = pushPartialAggHasBenefit(
      AttributeSet(rightKeys ++ rightGroupExps).toSeq, pushedRightProject)

    if (!pushLeftHasBenefit && !pushRightHasBenefit) {
      return agg
    }

    // Push a companion COUNT(child) alongside every decimal SUM(child): `replaceAliasName` needs
    // it to tell "this partial group overflowed" apart from "this partial group had no rows" (see
    // its comment). AVG's rewrite above already pushes a COUNT of the same child for its own
    // division, so this is a no-op there; it only adds anything new for a bare SUM.
    val decimalSumChildCounts: Seq[AggregateExpression] = aggregateExpressions.collect {
      case ae @ AggregateExpression(Sum(child, _, _), Complete, false, None, _)
          if ae.dataType.isInstanceOf[DecimalType] =>
        Count(child).toAggregateExpression()
    }
    val (leftAliasMap, rightAliasMap, _) = splitAggregateExpressions(
      aggregateExpressions ++ decimalSumChildCounts, pushedLeftProject, pushedRightProject)
    val remainingAggregateExps = rewrittenAgg.aggregateExpressions
      .filterNot(_.exists(_.isInstanceOf[AggregateFunction]))
    val (leftRemainingExps, rightRemainingExps, _) =
      split(remainingAggregateExps, pushedLeftProject, pushedRightProject)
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

    val newLeft = leftCnt.map(constructPartialAgg(newLeftJoinKeys, leftGroupExps,
      leftRemainingExps, leftAliasMap, _, pullOutedLeft)).getOrElse(pullOutedLeft)
    val newRight = rightCnt.map(constructPartialAgg(newRightJoinKeys, rightGroupExps,
      rightRemainingExps, rightAliasMap, _, pullOutedRight)).getOrElse(pullOutedRight)
    val newJoin = join.copy(left = newLeft, right = newRight, condition = newCond)

    val bothSideCntMultiplier: Option[Expression] =
      (leftCntAttr ++ rightCntAttr).map(_.asInstanceOf[Expression]).reduceLeftOption(_ * _)

    val newAggregateExps = rewrittenAgg.aggregateExpressions
      .map(replaceAliasName(leftAliasMap, pushLeftHasBenefit, rightCntAttr))
      .map(replaceAliasName(rightAliasMap, pushRightHasBenefit, leftCntAttr))
      .map { expr =>
        expr.transformUp {
          case e @ Count(Seq(IntegerLiteral(1))) =>
            Sum(bothSideCntMultiplier.getOrElse(Literal(1L)), defaultEvalContext, Some(e.dataType))
          case e @ Sum(v, evalContext, dt) if e.references.isEmpty =>
            val multiply = bothSideCntMultiplier
              .map(m => v.cast(e.dataType) * m.cast(e.dataType)).getOrElse(v)
            e.dataType match {
              case decType: DecimalType =>
                Sum(CheckOverflow(multiply, decType, evalContext.evalMode != EvalMode.ANSI),
                  evalContext, Some(decType))
              case _ =>
                Sum(multiply, evalContext, Some(dt.getOrElse(e.dataType)))
            }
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
      case agg @ Aggregate(_, _, j: Join, _) if j.children.exists(_.isInstanceOf[Aggregate]) => agg
      case agg @ Aggregate(_, _, Project(_, j: Join), _)
          if j.children.exists(_.isInstanceOf[Aggregate]) => agg

      case agg @ Aggregate(_, aggExps,
        j @ Join(_, _, Inner | LeftOuter | RightOuter | FullOuter | Cross, _, _), _)
          if !isPartial(agg) && aggExps.forall(_.deterministic) &&
            collectAggregateExprs(agg).forall(_.isDistinct) && supportedJoin(j) =>
        agg.copy(child = pushDistinctThroughJoin(j))

      case agg @ Aggregate(_, aggExps, p @ Project(_,
        j @ Join(_, _, Inner | LeftOuter | RightOuter | FullOuter | Cross, _, _)), _)
          if !isPartial(agg) && aggExps.forall(_.deterministic) &&
            collectAggregateExprs(agg).forall(_.isDistinct) && supportedJoin(j) =>
        agg.copy(child = p.copy(child = pushDistinctThroughJoin(j)))

      case agg @ Aggregate(groupExps, aggExps,
        j @ ExtractEquiJoinKeys(Inner, leftKeys, rightKeys, None, _, _, _, _), _)
          if !isPartial(agg) && groupExps.forall(_.isInstanceOf[Attribute]) &&
            leftKeys.nonEmpty &&
            aggExps.forall(e => e.deterministic && isSimpleExpression(e)) &&
            collectAggregateExprs(agg).forall(e => pushableAggExp(e) || pushableCountExp(e)) &&
            supportedJoin(j) =>
        pushAggThroughJoin(agg, j.output, leftKeys, rightKeys, j)

      case agg @ Aggregate(groupExps, aggExps, Project(projectList,
        j @ ExtractEquiJoinKeys(Inner, leftKeys, rightKeys, None, _, _, _, _)), _)
          if !isPartial(agg) && groupExps.forall(_.isInstanceOf[Attribute]) &&
            leftKeys.nonEmpty &&
            aggExps.forall(e => e.deterministic && isSimpleExpression(e)) &&
            projectList.forall(_.deterministic) &&
            collectAggregateExprs(agg).forall(e => pushableAggExp(e) || pushableCountExp(e)) &&
            supportedJoin(j) =>
        pushAggThroughJoin(agg, projectList, leftKeys, rightKeys, j)
    }
  }
}
