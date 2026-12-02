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

import org.scalatest.GivenWhenThen

import org.apache.spark.sql.catalyst.analysis._
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Sum}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.catalyst.statsEstimation.{StatsEstimationTestBase, StatsTestPlan}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DecimalType, DoubleType, LongType}

class PushPartialAggregationThroughJoinSuite
  extends StatsEstimationTestBase with PlanTest with GivenWhenThen {

  private implicit class CustomDslLogicalPlan(val logicalPlan: LogicalPlan) {
    def analyzePlan: LogicalPlan = EliminateSubqueryAliases(logicalPlan.analyze)
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    SQLConf.get.setConf(SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_ENABLED, true)
    SQLConf.get.setConf(SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO, 1.0)
    SQLConf.get.setConf(SQLConf.ANSI_ENABLED, false)
  }

  override def afterAll(): Unit = {
    SQLConf.get.unsetConf(SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_ENABLED)
    SQLConf.get.unsetConf(SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO)
    SQLConf.get.unsetConf(SQLConf.ANSI_ENABLED)
    super.afterAll()
  }

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches =
      Batch("Subqueries", Once,
        EliminateSubqueryAliases) ::
      Batch("Finish Analysis", Once,
        PullOutGroupingExpressions) ::
      Batch("Filter Pushdown", FixedPoint(10),
        PullOutGroupingExpressions,
        CombineFilters,
        PushPredicateThroughNonJoin,
        BooleanSimplification,
        PushPredicateThroughJoin,
        ColumnPruning,
        SimplifyCasts,
        CollapseProject) ::
      Batch("PushPartialAggregationThroughJoin", Once,
        PushPartialAggregationThroughJoin) :: Nil
  }

  private val columnInfo: AttributeMap[ColumnStat] = AttributeMap(Seq(
    attr("a") -> ColumnStat(distinctCount = Some(10), min = Some(1), max = Some(100),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
    attr("b") -> ColumnStat(distinctCount = Some(100), min = Some(1), max = Some(100),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
    attr("c") -> ColumnStat(distinctCount = Some(1000), min = Some(1), max = Some(1000),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
    attr("x") -> ColumnStat(distinctCount = Some(10), min = Some(1), max = Some(100),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
    attr("y") -> ColumnStat(distinctCount = Some(100), min = Some(1), max = Some(100),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
    attr("z") -> ColumnStat(distinctCount = Some(1000), min = Some(1), max = Some(1000),
      nullCount = Some(4), avgLen = Some(4), maxLen = Some(4))))

  private val nameToAttr: Map[String, Attribute] = columnInfo.map(kv => kv._1.name -> kv._1)
  private val nameToColInfo: Map[String, (Attribute, ColumnStat)] =
    columnInfo.map(kv => kv._1.name -> kv)

  val rowCount = 1000
  private val testRelation1 = StatsTestPlan(
    outputList = Seq("a", "b", "c").map(nameToAttr),
    rowCount,
    size = Some(rowCount * (8 + 4)),
    attributeStats = AttributeMap(Seq("a", "b", "c").map(nameToColInfo)))
  private val testRelation2 = StatsTestPlan(
    outputList = Seq("x", "y", "z").map(nameToAttr),
    rowCount,
    size = Some(rowCount * (8 + 4)),
    attributeStats = AttributeMap(Seq("x", "y", "z").map(nameToColInfo)))

  private val testRelation3 =
    LocalRelation($"a".decimal(17, 2), $"b".decimal(17, 2), $"c".decimal(17, 2))
  private val testRelation4 =
    LocalRelation($"x".decimal(17, 2), $"y".decimal(17, 2), $"z".decimal(17, 2))

  // Fully-unique join key (NDV == rowCount), so grouping or joining on it alone never clears any
  // benefit ratio > 0 -- used below as an outer-join partner that stays out of the way so the
  // test's focus remains on the nested join's left side.
  private val testRelation5 = StatsTestPlan(
    outputList = Seq(attr("p")),
    rowCount,
    size = Some(rowCount * 8),
    attributeStats = AttributeMap(Seq(attr("p") ->
      ColumnStat(distinctCount = Some(rowCount), min = Some(1), max = Some(rowCount),
        nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)))))

  private def partialAgg(
      groupingExpressions: Seq[Expression],
      aggregateExpressions: Seq[NamedExpression],
      child: LogicalPlan): Aggregate = {
    Aggregate(groupingExpressions, aggregateExpressions, child, hint = Some(PartialAggregateHint))
  }

  private def sumWithAnsi(
      sum: Expression,
      ansiEnabled: Boolean = conf.ansiEnabled): AggregateExpression = {
    Sum(sum, NumericEvalContext(EvalMode.fromBoolean(ansiEnabled))).toAggregateExpression()
  }

  test("Push down sum") {
    Given("Push both side")
    withSQLConf(SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "1.0") {
      val originalQuery = testRelation1
        .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
        .groupBy($"b")(sum($"c").as("sum_c"))
        .analyze

      val correctLeft = partialAgg(Seq($"a", $"b"), Seq($"a", $"b", sum($"c").as("_pushed_sum_c")),
        testRelation1.select($"a", $"b", $"c")).as("l")
      val correctRight = partialAgg(Seq($"x"), Seq($"x", count(1).as("cnt")),
        testRelation2.select($"x")).as("r")

      val correctAnswer =
        correctLeft.join(correctRight,
          joinType = Inner, condition = Some($"a" === $"x"))
          .select($"b", $"_pushed_sum_c", $"cnt")
          .groupBy($"b")(sumWithAnsi($"_pushed_sum_c" * $"cnt").as("sum_c"))
          .analyze

      comparePlans(Optimize.execute(originalQuery), correctAnswer)
    }

    Given("Push right side")
    withSQLConf(SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "0.05") {
      val originalQuery = testRelation1
        .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
        .groupBy($"b")(sum($"c").as("sum_c"))
        .analyze

      val correctLeft = testRelation1.select($"a", $"b", $"c").as("l")
      val correctRight = partialAgg(Seq($"x"), Seq($"x", count(1).as("cnt")),
        testRelation2.select($"x")).as("r")

      val correctAnswer =
        correctLeft.join(correctRight,
          joinType = Inner, condition = Some($"a" === $"x"))
          .select($"b", $"c", $"cnt")
          .groupBy($"b")(sumWithAnsi($"c" * $"cnt").as("sum_c"))
          .analyze

      comparePlans(Optimize.execute(originalQuery), correctAnswer)
    }

    Given("Push left side")
    withSQLConf(SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "0.05") {
      val originalQuery = testRelation1
        .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
        .groupBy($"y")(sum($"z").as("sum_z"))
        .analyze

      val correctLeft = partialAgg(Seq($"a"), Seq($"a", count(1).as("cnt")),
        testRelation1.select($"a")).as("l")
      val correctRight = testRelation2.select($"x", $"y", $"z").as("r")

      val correctAnswer =
        correctLeft.join(correctRight,
          joinType = Inner, condition = Some($"a" === $"x"))
          .select($"cnt", $"y", $"z")
          .groupBy($"y")(sumWithAnsi($"z".cast(LongType) * $"cnt").as("sum_z"))
          .analyze

      comparePlans(Optimize.execute(originalQuery), correctAnswer)
    }
  }

  test("Push down count") {
    Given("Push both side")
    withSQLConf(SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "1.0") {
      val originalQuery = testRelation1
        .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
        .groupBy($"b")(count($"c").as("cnt"))
        .analyze

      val correctLeft = partialAgg(Seq($"a", $"b"),
        Seq($"a", $"b", count($"c").as("_pushed_count_c")),
        testRelation1.select($"a", $"b", $"c")).as("l")
      val correctRight = partialAgg(Seq($"x"), Seq($"x", count(1).as("cnt")),
        testRelation2.select($"x")).as("r")

      val correctAnswer = correctLeft.join(correctRight, joinType = Inner,
        condition = Some($"a" === $"x"))
        .select($"b", $"l._pushed_count_c", $"r.cnt")
        .groupBy($"b")(sumWithAnsi($"l._pushed_count_c" * $"r.cnt").as("cnt"))
        .analyze

      comparePlans(Optimize.execute(originalQuery), correctAnswer)
    }

    Given("Push right side")
    withSQLConf(SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "0.05") {
      val originalQuery = testRelation1
        .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
        .groupBy($"b")(count($"c").as("cnt"))
        .analyze

      val correctLeft = testRelation1.select($"a", $"b", $"c").as("l")
      val correctRight = partialAgg(Seq($"x"), Seq($"x", count(1).as("cnt")),
        testRelation2.select($"x")).as("r")

      val correctAnswer = correctLeft.join(correctRight, joinType = Inner,
        condition = Some($"a" === $"x"))
        .select($"b", $"c", $"r.cnt")
        .groupBy($"b")(sumWithAnsi(
          If(IsNull($"c"), Literal(0L, LongType), Literal(1L, LongType)) * $"r.cnt").as("cnt"))
        .analyze

      comparePlans(Optimize.execute(originalQuery), correctAnswer)
    }

    Given("Push left side")
    withSQLConf(SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "0.05") {
      val originalQuery = testRelation1
        .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
        .groupBy($"y")(count($"z").as("cnt"))
        .analyze

      val correctLeft = partialAgg(Seq($"a"), Seq($"a", count(1).as("cnt")),
        testRelation1.select($"a")).as("l")
      val correctRight = testRelation2.select($"x", $"y", $"z").as("r")

      val correctAnswer =
        correctLeft.join(correctRight,
          joinType = Inner, condition = Some($"a" === $"x"))
          .select($"cnt", $"y", $"z")
          .groupBy($"y")(sumWithAnsi(
            If(IsNull($"z"), Literal(0L, LongType), Literal(1L, LongType)) * $"l.cnt").as("cnt"))
          .analyze

      comparePlans(Optimize.execute(originalQuery), correctAnswer)
    }
  }

  test("Push down avg") {
    Given("Push both side")
    withSQLConf(SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "1.0") {
      val originalQuery = testRelation1
        .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
        .groupBy($"b")(avg($"c").as("avg_c"))
        .analyze

      val correctLeft = partialAgg(Seq($"a", $"b"),
        Seq($"a", $"b", sumWithAnsi($"c").as("_pushed_sum_c"),
          count($"c").as("_pushed_count_c")),
        testRelation1.select($"a", $"b", $"c")).as("l")
      val correctRight = partialAgg(Seq($"x"),
        Seq($"x", count(1).as("cnt")),
        testRelation2.select($"x")).as("r")
      val newAvg =
        Divide(sumWithAnsi($"l._pushed_sum_c" * $"r.cnt").cast(DoubleType),
          sumWithAnsi($"l._pushed_count_c" * $"r.cnt").cast(DoubleType),
          EvalMode.LEGACY)

      val correctAnswer = correctLeft.join(correctRight, joinType = Inner,
        condition = Some($"a" === $"x"))
        .select($"b", $"l._pushed_sum_c", $"l._pushed_count_c", $"r.cnt")
        .groupBy($"b")(newAvg.as("avg_c"))
        .analyze

      comparePlans(Optimize.execute(originalQuery), correctAnswer)
    }

    Given("Push right side")
    withSQLConf(SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "0.05") {
      val originalQuery = testRelation1
        .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
        .groupBy($"b")(avg($"c").as("avg_c"))
        .analyze

      val correctLeft = testRelation1.select($"a", $"b", $"c").as("l")
      val correctRight = partialAgg(Seq($"x"),
        Seq($"x", count(1).as("cnt")),
        testRelation2.select($"x")).as("r")
      val newAvg =
        Divide(sumWithAnsi($"l.c".cast(LongType) * $"r.cnt").cast(DoubleType),
          sumWithAnsi(
            If(IsNull($"c"), Literal(0L, LongType), Literal(1L, LongType)) * $"r.cnt")
            .cast(DoubleType),
          EvalMode.LEGACY)

      val correctAnswer = correctLeft.join(correctRight, joinType = Inner,
        condition = Some($"a" === $"x"))
        .select($"b", $"l.c", $"r.cnt")
        .groupBy($"b")(newAvg.as("avg_c"))
        .analyze

      comparePlans(Optimize.execute(originalQuery), correctAnswer)
    }

    Given("Push left side")
    withSQLConf(SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "0.05") {
      val originalQuery = testRelation1
        .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
        .groupBy($"y")(avg($"z").as("avg_z"))
        .analyze

      val correctLeft = partialAgg(Seq($"a"), Seq($"a", count(1).as("cnt")),
        testRelation1.select($"a")).as("l")
      val correctRight = testRelation2.select($"x", $"y", $"z").as("r")
      val newAvg =
        Divide(sumWithAnsi($"r.z".cast(LongType) * $"l.cnt").cast(DoubleType),
          sumWithAnsi(
            If(IsNull($"z"), Literal(0L, LongType), Literal(1L, LongType)) * $"l.cnt")
            .cast(DoubleType),
          EvalMode.LEGACY)

      val correctAnswer = correctLeft.join(correctRight, joinType = Inner,
        condition = Some($"a" === $"x"))
        .select($"l.cnt", $"y", $"r.z")
        .groupBy($"y")(newAvg.as("avg_z"))
        .analyze

      comparePlans(Optimize.execute(originalQuery), correctAnswer)
    }
  }

  test("Push down first and last") {
    val originalQuery = testRelation1
      .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
      .groupBy($"b")(first($"c").as("first_c"), last($"c").as("last_c"))
      .analyze

    val correctLeft = partialAgg(Seq($"a", $"b"),
      Seq($"a", $"b", first($"c").as("_pushed_first_c"), last($"c").as("_pushed_last_c")),
      testRelation1.select($"a", $"b", $"c")).as("l")
    val correctRight = partialAgg(Seq($"x"), Seq($"x"), testRelation2.select($"x")).as("r")

    val correctAnswer = correctLeft.join(correctRight, joinType = Inner,
      condition = Some($"a" === $"x"))
      .select($"b", $"l._pushed_first_c", $"l._pushed_last_c")
      .groupBy($"b")(first($"_pushed_first_c").as("first_c"), last($"_pushed_last_c").as("last_c"))
      .analyze

    comparePlans(Optimize.execute(originalQuery), correctAnswer)
  }

  test("Push down max and min") {
    val originalQuery = testRelation1
      .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
      .groupBy($"b")(max($"c").as("max_c"), min($"c").as("min_c"))
      .analyze

    val correctLeft = partialAgg(Seq($"a", $"b"),
      Seq($"a", $"b", max($"c").as("_pushed_max_c"), min($"c").as("_pushed_min_c")),
      testRelation1.select($"a", $"b", $"c")).as("l")
    val correctRight = partialAgg(Seq($"x"), Seq($"x"), testRelation2.select($"x")).as("r")

    val correctAnswer = correctLeft.join(correctRight, joinType = Inner,
      condition = Some($"a" === $"x"))
      .select($"b", $"l._pushed_max_c", $"l._pushed_min_c")
      .groupBy($"b")(max($"_pushed_max_c").as("max_c"), min($"_pushed_min_c").as("min_c"))
      .analyze

    comparePlans(Optimize.execute(originalQuery), correctAnswer)
  }

  test("Push down sum(2), sum(2.5BD), avg(2), min(2), max(2), first(2) and last(2)") {
    val originalQuery = testRelation1
      .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
      .groupBy($"b")(sum(Literal(2)).as("sum_2"), sum(Literal(BigDecimal("2.5"))).as("sum_25"),
        avg(Literal(2)).as("avg_2"),
        min(Literal(2)).as("min_2"), max(Literal(2)).as("max_2"),
        first(Literal(2)).as("first_2"), last(Literal(2)).as("last_2"))
      .analyze

    val correctLeft = partialAgg(Seq($"a", $"b"), Seq($"a", $"b", count(1).as("cnt")),
      testRelation1.select($"a", $"b")).as("l")
    val correctRight = partialAgg(Seq($"x"), Seq($"x", count(1).as("cnt")),
      testRelation2.select($"x")).as("r")

    val correctAnswer =
      correctLeft.join(correctRight,
        joinType = Inner, condition = Some($"a" === $"x"))
        .select($"b", $"l.cnt", $"r.cnt")
        .groupBy($"b")(sumWithAnsi(Literal(2).cast(LongType) * ($"l.cnt" * $"r.cnt")).as("sum_2"),
          CheckOverflow(
            sumWithAnsi(
              CheckOverflow(Literal(BigDecimal("2.5")).cast(DecimalType(12, 1)) *
                ($"l.cnt" * $"r.cnt").cast(DecimalType(12, 1)),
                DecimalType(12, 1), !conf.ansiEnabled),
              conf.ansiEnabled),
            DecimalType(12, 1), !conf.ansiEnabled).as("sum_25"),
          avg(Literal(2)).as("avg_2"),
          min(Literal(2)).as("min_2"), max(Literal(2)).as("max_2"),
          first(Literal(2)).as("first_2"), last(Literal(2)).as("last_2"))
        .analyzePlan

    comparePlans(Optimize.execute(originalQuery), correctAnswer)
  }

  test("Push distinct") {
    Seq(-1, 10000).foreach { threshold =>
      withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> threshold.toString) {
        Seq(Inner, LeftOuter, RightOuter, FullOuter, Cross).foreach { joinType =>
          val originalQuery = testRelation1
            .join(testRelation2, joinType = joinType, condition = Some($"a" === $"x"))
            .groupBy($"b", $"y")($"b", $"y")
            .analyze

          val correctLeft = partialAgg(Seq($"a", $"b"), Seq($"a", $"b"),
            testRelation1.select($"a", $"b")).as("l")
          val correctRight = partialAgg(Seq($"x", $"y"), Seq($"x", $"y"),
            testRelation2.select($"x", $"y")).as("r")
          val correctAnswer = correctLeft.join(correctRight, joinType = joinType,
            condition = Some($"a" === $"x"))
            .select($"b", $"y")
            .groupBy($"b", $"y")($"b", $"y")
            .analyze

          comparePlans(Optimize.execute(originalQuery), correctAnswer)
        }
      }
    }
  }

  test("Push distinct for sum(distinct c) and count(distinct c)") {
    Seq(-1, 10000).foreach { threshold =>
      withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> threshold.toString) {
        Seq(Inner, LeftOuter, RightOuter, FullOuter).foreach { joinType =>
          val originalQuery = testRelation1
            .join(testRelation2, joinType = joinType, condition = Some($"a" === $"x"))
            .groupBy($"b")(sumDistinct($"c"), countDistinct($"c"))

          val correctLeft =
            partialAgg(Seq($"a", $"b", $"c"), Seq($"a", $"b", $"c"), testRelation1).as("l")
          val correctRight =
            partialAgg(Seq($"x"), Seq($"x"), testRelation2.select($"x")).as("r")

          val correctAnswer = correctLeft.join(correctRight, joinType = joinType,
            condition = Some($"a" === $"x"))
            .select($"b", $"c")
            .groupBy($"b")(sumDistinct($"c"), countDistinct($"c"))

          comparePlans(Optimize.execute(originalQuery.analyze), correctAnswer.analyze)
        }
      }
    }
  }

  test("Complex join condition") {
    val originalQuery = testRelation1
      .join(testRelation2, joinType = Inner, condition = Some($"a" + 1 === $"x" + 2))
      .groupBy($"b")(max($"c").as("max_c"))
      .analyze

    val correctLeft = partialAgg(Seq($"_pullout_a", $"b"),
      Seq($"_pullout_a", $"b", max($"c").as("_pushed_max_c")),
      testRelation1.select($"b", $"c", ($"a" + 1).as("_pullout_a"))).as("l")
    val correctRight = partialAgg(Seq($"_pullout_x"), Seq($"_pullout_x"),
      testRelation2.select(($"x" + 2).as("_pullout_x"))).as("r")

    val correctAnswer = correctLeft.join(correctRight, joinType = Inner,
      condition = Some($"_pullout_a" === $"_pullout_x"))
      .select($"b", $"l._pushed_max_c")
      .groupBy($"b")(max($"_pushed_max_c").as("max_c"))
      .analyzePlan

    comparePlans(Optimize.execute(originalQuery), correctAnswer)
  }

  test("Complex grouping keys") {
    withSQLConf(SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "0.2") {
      val originalQuery = testRelation1
        .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
        .groupBy($"b" + 1)(max($"c").as("max_c"))
        .analyze

      val correctLeft = partialAgg(Seq($"a", $"_groupingexpression"),
        Seq($"a", $"_groupingexpression", max($"c").as("_pushed_max_c")),
        testRelation1.select($"a", $"c", ($"b" + 1).as("_groupingexpression"))).as("l")
      val correctRight = partialAgg(Seq($"x"), Seq($"x"),
        testRelation2.select($"x")).as("r")

      val correctAnswer = correctLeft.join(correctRight, joinType = Inner,
        condition = Some($"x" === $"a"))
        .select($"l._groupingexpression", $"l._pushed_max_c")
        .groupBy($"_groupingexpression")(max($"_pushed_max_c").as("max_c"))
        .analyzePlan

      comparePlans(Optimize.execute(originalQuery), correctAnswer)
    }
  }

  test("Complex expressions between Aggregate and Join") {
    withSQLConf(SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "0.2") {
      val originalQuery = testRelation1
        .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
        .select(($"a" + 1).as("a1"), $"b")
        .groupBy($"a1")(max($"b").as("max_b"))
        .analyze

      val correctLeft = partialAgg(Seq($"a", $"a1"),
        Seq($"a", $"a1", max($"b").as("_pushed_max_b")),
        testRelation1.select($"a", ($"a" + 1).as("a1"), $"b")).as("l")
      val correctRight = partialAgg(Seq($"x"), Seq($"x"),
        testRelation2.select($"x")).as("r")

      val correctAnswer = correctLeft.join(correctRight, joinType = Inner,
        condition = Some($"x" === $"a"))
        .select($"a1", $"l._pushed_max_b")
        .groupBy($"a1")(max($"_pushed_max_b").as("max_b"))
        .analyzePlan

      comparePlans(Optimize.execute(originalQuery), correctAnswer)
    }
  }

  test("Decimal type sum") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> s"$ansiEnabled") {
        val originalQuery = testRelation3
          .join(testRelation4, joinType = Inner, condition = Some($"a" === $"x"))
          .groupBy($"b")(sum($"c").as("sum_c"))
          .analyze

        val leftAggs = if (ansiEnabled) {
          Seq($"a", $"b", sum($"c").as("_pushed_sum_c"))
        } else {
          Seq($"a", $"b", sum($"c").as("_pushed_sum_c"), count($"c").as("_pushed_count_c"))
        }
        val correctLeft = partialAgg(Seq($"a", $"b"),
          leftAggs,
          testRelation3.select($"a", $"b", $"c")).as("l")
        val correctRight = partialAgg(Seq($"x"), Seq($"x", count(1).as("cnt")),
          testRelation4.select($"x")).as("r")

        val projectList = if (ansiEnabled) {
          Seq($"b", $"_pushed_sum_c", $"cnt")
        } else {
          Seq($"b", $"_pushed_sum_c", $"l._pushed_count_c", $"cnt")
        }
        val newChild = $"_pushed_sum_c" * $"cnt".cast(DecimalType.LongDecimal)
        val newSum = CheckOverflow(
          sumWithAnsi(newChild, ansiEnabled), DecimalType(27, 2), !ansiEnabled)
        val aggExpr = if (ansiEnabled) {
          newSum
        } else {
          val overflowed = max(org.apache.spark.sql.catalyst.expressions.And(
            Not(EqualTo($"l._pushed_count_c", Literal(0L))), IsNull(newChild)))
          If(overflowed, Literal(null, DecimalType(27, 2)), newSum)
        }
        val correctAnswer =
          correctLeft.join(correctRight,
            joinType = Inner, condition = Some($"a" === $"x"))
            .select(projectList: _*)
            .groupBy($"b")(aggExpr.as("sum_c"))
            .analyzePlan

        comparePlans(Optimize.execute(originalQuery), correctAnswer)
      }
    }
  }

  test("Decimal type count") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> s"$ansiEnabled") {
        val originalQuery = testRelation3
          .join(testRelation4, joinType = Inner, condition = Some($"a" === $"x"))
          .groupBy($"b")(count($"c").as("count_c"))

        val correctLeft = partialAgg(Seq($"a", $"b"),
          Seq($"a", $"b", count($"c").as("_pushed_count_c")),
          testRelation3.select($"a", $"b", $"c")).as("l")
        val correctRight = partialAgg(Seq($"x"), Seq($"x", count(1).as("cnt")),
          testRelation4.select($"x")).as("r")

        val correctAnswer =
          correctLeft.join(correctRight,
            joinType = Inner, condition = Some($"a" === $"x"))
            .select($"b", $"_pushed_count_c", $"cnt")
            .groupBy($"b")(sumWithAnsi($"_pushed_count_c" * $"cnt", ansiEnabled)
              .as("count_c"))
            .analyzePlan

        comparePlans(Optimize.execute(originalQuery.analyze), correctAnswer)
      }
    }
  }

  test("Decimal type avg") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> s"$ansiEnabled") {
        val originalQuery = testRelation3
          .join(testRelation4, joinType = Inner, condition = Some($"a" === $"x"))
          .groupBy($"b")(avg($"c").as("avg_c"))
          .analyze

        val correctLeft = partialAgg(Seq($"a", $"b"),
          Seq($"a", $"b",
            count($"c").as("_pushed_count_c"),
            sumWithAnsi($"c", ansiEnabled).as("_pushed_sum_c")),
          testRelation3.select($"a", $"b", $"c")).as("l")
        val correctRight = partialAgg(Seq($"x"), Seq($"x", count(1).as("cnt")),
          testRelation4.select($"x")).as("r")

        val context = originalQuery.analyzePlan.asInstanceOf[Aggregate]
          .aggregateExpressions
          .flatMap(_.collect { case average: Average => average }).head.getContextOrNull()

        val countSum = sumWithAnsi($"l._pushed_count_c" * $"r.cnt", ansiEnabled)
        val newChild = $"_pushed_sum_c" * Cast($"r.cnt", DecimalType.LongDecimal)
        val newSum = CheckOverflow(
          sumWithAnsi(newChild, ansiEnabled), DecimalType(27, 2), !ansiEnabled)
        val dividend = if (ansiEnabled) {
          newSum
        } else {
          val overflowed = max(org.apache.spark.sql.catalyst.expressions.And(
            Not(EqualTo($"l._pushed_count_c", Literal(0L))), IsNull(newChild)))
          If(overflowed, Literal(null, DecimalType(27, 2)), newSum)
        }

        val correctAnswer =
          correctLeft.join(correctRight,
            joinType = Inner, condition = Some($"a" === $"x"))
            .select($"b", $"_pushed_sum_c", $"l._pushed_count_c", $"r.cnt")
            .groupBy($"b")(
              If(EqualTo(countSum, Literal(0L)),
                Literal(null, DecimalType(21, 6)),
                DecimalDivideWithOverflowCheck(
                  dividend,
                  Cast(countSum, DecimalType.LongDecimal),
                  DecimalType(21, 6),
                  context,
                  !ansiEnabled)).as("avg_c"))
            .analyzePlan

        comparePlans(Optimize.execute(originalQuery), correctAnswer)
      }
    }
  }

  test("Add join condition references to split list") {
    val originalQuery = testRelation1
      .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
      .groupBy($"b")(sum($"c").as("sum_c"))
      .analyze

    val correctLeft = partialAgg(Seq($"a", $"b"), Seq($"a", $"b", sum($"c").as("_pushed_sum_c")),
      testRelation1.select($"a", $"b", $"c")).as("l")
    val correctRight = partialAgg(Seq($"x"), Seq($"x", count(1).as("cnt")),
      testRelation2.select($"x")).as("r")

    val correctAnswer =
      correctLeft.join(correctRight,
        joinType = Inner, condition = Some($"a" === $"x"))
        .select($"b", $"_pushed_sum_c", $"cnt")
        .groupBy($"b")(sumWithAnsi($"_pushed_sum_c" * $"cnt").as("sum_c"))
        .analyzePlan

    comparePlans(Optimize.execute(originalQuery), correctAnswer)
  }

  test("Aggregate expression's references from Alias") {
    val originalQuery = testRelation1
      .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
      .select($"b", $"c".as("new_c"))
      .groupBy($"b")(sum($"new_c").as("sum_new_c"))
      .analyze

    val correctLeft = partialAgg(Seq($"a", $"b"),
      Seq($"a", $"b", sum($"new_c").as("_pushed_sum_new_c")),
      testRelation1.select($"a", $"b", $"c".as("new_c"))).as("l")
    val correctRight = partialAgg(Seq($"x"), Seq($"x", count(1).as("cnt")),
      testRelation2.select($"x")).as("r")

    val correctAnswer =
      correctLeft.join(correctRight,
        joinType = Inner, condition = Some($"a" === $"x"))
        .select($"b", $"_pushed_sum_new_c", $"cnt")
        .groupBy($"b")(sumWithAnsi($"_pushed_sum_new_c" * $"cnt")
          .as("sum_new_c"))
        .analyzePlan

    comparePlans(Optimize.execute(originalQuery), correctAnswer)
  }

  test("Skip partial aggregate if can't reduce data") {
    val originalQuery = testRelation1
      .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
      .groupBy($"a")(sum($"c").as("sum_c"))
      .analyze

    val correctLeft = partialAgg(Seq($"a"), Seq($"a", sum($"c").as("_pushed_sum_c")),
      testRelation1.select($"a", $"c")).as("l")
    val correctRight = partialAgg(Seq($"x"), Seq($"x", count(1).as("cnt")),
      testRelation2.select($"x")).as("r")

    val correctAnswer =
      correctLeft.join(correctRight, joinType = Inner, condition = Some($"a" === $"x"))
        .select($"a", $"_pushed_sum_c", $"cnt")
        .groupBy($"a")(sumWithAnsi($"_pushed_sum_c" * $"cnt").as("sum_c"))
        .analyze

    comparePlans(Optimize.execute(originalQuery), correctAnswer)
  }

  // The following tests are unsupported cases

  test("Do not push down count if grouping is empty") {
    val originalQuery = testRelation1
      .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
      .groupBy()(count(1).as("cnt"))
      .analyze

    comparePlans(Optimize.execute(originalQuery), ColumnPruning(originalQuery))
  }

  test("Do not push down avg if grouping is empty") {
    val originalQuery = testRelation1
      .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
      .groupBy()(avg($"y").as("avg_y"))
      .analyze

    comparePlans(Optimize.execute(originalQuery), ColumnPruning(originalQuery))
  }

  test("Do not push down if the aggregate references from both left and right side") {
    val originalQuery1 = testRelation1
      .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
      .groupBy($"b")(sum($"c" + $"y").as("sum_c_y"))
      .analyze

    comparePlans(Optimize.execute(originalQuery1), ColumnPruning(originalQuery1))

    val originalQuery2 = testRelation1
      .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
      .select($"b", ($"c" + $"y").as("cy"))
      .groupBy($"b")(sum($"cy").as("sum_c_y"))
      .analyze

    comparePlans(Optimize.execute(originalQuery2), ColumnPruning(originalQuery2))
  }

  test("Do not push down if grouping references from left and right side") {
    val originalQuery = testRelation1
      .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
      .groupBy($"b" + $"y")(sum($"z").as("sum_z"))
      .analyze

    comparePlans(Optimize.execute(originalQuery),
      CollapseProject(ColumnPruning(PullOutGroupingExpressions(originalQuery))))
  }

  test("Do not push down if join condition is empty or contains unequal expression") {
    Seq(None, Some($"a" > $"x")).foreach { condition =>
      val originalQuery = testRelation1
        .join(testRelation2, joinType = Inner, condition = condition)
        .groupBy($"b")(sum($"y").as("sum_y"))
        .analyze

      comparePlans(Optimize.execute(originalQuery), ColumnPruning(originalQuery))
    }
  }

  test("Do not push down aggregate expressions if it's not Inner Join") {
    Seq(LeftOuter, RightOuter, FullOuter).foreach { joinType =>
      val originalQuery = testRelation1
        .join(testRelation2, joinType = joinType, condition = Some($"a" === $"x"))
        .groupBy($"b")(sum($"c").as("sum_c"))
        .analyze

      comparePlans(Optimize.execute(originalQuery), ColumnPruning(originalQuery))
    }
  }

  test("Do not push down aggregate expressions if it's not pushable expression") {
    val originalQuery = testRelation1
      .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
      .groupBy($"b")(bitAnd($"c").as("bitAnd_c"))
      .analyze

    comparePlans(Optimize.execute(originalQuery), ColumnPruning(originalQuery))
  }

  test("Do not push down aggregate expressions if the aggregate leaves size exceeds 2") {
    val originalQuery = testRelation1
      .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
      .groupBy($"b")(sum(If($"y".likeAny("%a%"), $"z" + 1, $"z" + 2)).as("sum_z"))
      .analyze

    comparePlans(Optimize.execute(originalQuery), ColumnPruning(originalQuery))
  }

  test("Do not push down aggregate expressions if the aggregate filter is not empty") {
    val originalQuery = testRelation1
      .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
      .groupBy($"b")(sum($"c", Some($"c" > 1)).as("sum_c"))
      .analyze

    comparePlans(Optimize.execute(originalQuery), ColumnPruning(originalQuery))
  }

  // Calcite's AggregateJoinTransposeRule (the closest sibling of this rule in another engine)
  // historically mishandled these two shapes (CALCITE-1544, CALCITE-2105): grouping by the join
  // key itself, and a global (grouping-less) aggregate pushed through a join.
  test("Group by the join key itself") {
    val originalQuery = testRelation1
      .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
      .groupBy($"a")($"a")
      .analyze

    val correctLeft = partialAgg(Seq($"a"), Seq($"a"), testRelation1.select($"a")).as("l")
    val correctRight = partialAgg(Seq($"x"), Seq($"x"), testRelation2.select($"x")).as("r")
    val correctAnswer =
      correctLeft.join(correctRight, joinType = Inner, condition = Some($"a" === $"x"))
        .select($"a")
        .groupBy($"a")($"a")
        .analyze

    comparePlans(Optimize.execute(originalQuery), correctAnswer)
  }

  test("Global sum (no group by) pushed through join") {
    val originalQuery = testRelation1
      .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
      .groupBy()(sum($"c").as("sum_c"))
      .analyze

    val correctLeft = partialAgg(Seq($"a"), Seq($"a", sum($"c").as("_pushed_sum_c")),
      testRelation1.select($"a", $"c")).as("l")
    val correctRight = partialAgg(Seq($"x"), Seq($"x", count(1).as("cnt")),
      testRelation2.select($"x")).as("r")
    val correctAnswer =
      correctLeft.join(correctRight, joinType = Inner, condition = Some($"a" === $"x"))
        .select($"_pushed_sum_c", $"cnt")
        .groupBy()(sumWithAnsi($"_pushed_sum_c" * $"cnt").as("sum_c"))
        .analyze

    comparePlans(Optimize.execute(originalQuery), correctAnswer)
  }

  test("Skip partial aggregate when filter shrinks row count close to grouping column NDV") {
    withSQLConf(
      SQLConf.CBO_ENABLED.key -> "true",
      SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "0.5") {
      // `a === 1` filters `testRelation1` from 1000 rows down to 100 rows. `FilterEstimation`
      // linearly scales `b`'s distinctCount from 100 down to 10, which would give a naive ratio of
      // 10 / 100 = 0.10 <= 0.5, but Yao's occupancy formula estimates ~65.1 distinct `b` values in
      // 100 rows (ratio ~0.65 > 0.5), so only the unfiltered right side should be pushed down.
      val originalQuery = testRelation1.where($"a" === 1)
        .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
        .groupBy($"b")(sum($"c").as("sum_c"))
        .analyze

      val correctLeft = testRelation1.where($"a" === 1).select($"a", $"b", $"c").as("l")
      val correctRight = partialAgg(Seq($"x"), Seq($"x", count(1).as("cnt")),
        testRelation2.select($"x")).as("r")
      val correctAnswer =
        correctLeft.join(correctRight, joinType = Inner, condition = Some($"a" === $"x"))
          .select($"b", $"c", $"cnt")
          .groupBy($"b")(sumWithAnsi($"c" * $"cnt").as("sum_c"))
          .analyze

      comparePlans(Optimize.execute(originalQuery), correctAnswer)
    }
  }

  test("Resolve grouping column stats through a deterministic single-reference alias") {
    withSQLConf(SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "0.5") {
      // Mirrors how Spark pads a CHAR(n) column through a separate Project
      // (`static_invoke(CharVarcharCodegenUtils.readSidePadding(...))`) before it reaches the
      // join: the grouping column is a deterministic, single-reference function of the
      // underlying column (here a Cast), materialized through its own Project rather than a
      // plain rename. Resolving through it to `b`'s real stats (distinctCount 100, merged with
      // join key `a`'s distinctCount 10 from the same relation, ratio 0.1) is required for the
      // left side to be pushed down; without it, the grouping column's distinct count falls back
      // to the full row count (ratio 1.0), which exceeds 0.5 and blocks the push.
      val leftChild = testRelation1.select($"a", $"c", $"b".cast(LongType).as("b2"))
      val originalQuery = leftChild
        .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
        .groupBy($"b2")(sum($"c").as("sum_c"))
        .analyze

      val correctLeft = partialAgg(Seq($"a", $"b2"),
        Seq($"a", $"b2", sum($"c").as("_pushed_sum_c")),
        leftChild).as("l")
      val correctRight = partialAgg(Seq($"x"), Seq($"x", count(1).as("cnt")),
        testRelation2.select($"x")).as("r")

      val correctAnswer =
        correctLeft.join(correctRight, joinType = Inner, condition = Some($"a" === $"x"))
          .select($"b2", $"_pushed_sum_c", $"cnt")
          .groupBy($"b2")(sumWithAnsi($"_pushed_sum_c" * $"cnt").as("sum_c"))
          .analyzePlan

      comparePlans(Optimize.execute(originalQuery), correctAnswer)
    }
  }

  test("Do not push down when composite join keys together exceed benefit ratio") {
    withSQLConf(SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "0.5") {
      // Individually `a` (NDV 10, ratio 0.01) and `b` (NDV 100, ratio 0.10) are below 0.5, but
      // as a composite equi-join key `(a, b)` they have 10 * 100 = 1000 distinct pairs (ratio 1.0).
      val originalQuery = testRelation1
        .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x" && $"b" === $"y"))
        .groupBy($"a")(sum($"c").as("sum_c"))
        .analyze

      comparePlans(Optimize.execute(originalQuery), ColumnPruning(originalQuery))
    }
  }

  test("Do not push down when a multi-way star join's masked row count overstates benefit") {
    withSQLConf(SQLConf.PARTIAL_AGGREGATION_OPTIMIZATION_BENEFIT_RATIO.key -> "0.2") {
      // Star-join shape: one large unfiltered "fact" leaf (testRelation1) inner-joined to a
      // filtered "dimension" leaf (testRelation2, `y === 1` shrinks it 1000 -> 10 rows), then
      // joined to a third, fully-unique leaf (testRelation5) that keeps the right side of the
      // outer join from being pushed on its own account.
      //
      // `JoinEstimation` estimates the inner join's own rowCount at 1000 -- the dimension leaf's
      // filter selectivity is masked because `JoinEstimation` scales column stats, not the join's
      // own cardinality, by a child filter below it. Naively computing
      // `pushPartialAggHasBenefit` off that masked 1000 would estimate grouping column `b`'s
      // (NDV 100 of 1000) conditional distinct count via Yao's formula at rowCount == n0, i.e.
      // `d0.min(rowCount) = 100`, for a ratio of 100 / 1000 = 0.1 <= 0.2 -- wrongly deciding to
      // push. `collectLeafSelectivities` instead bounds the subtree's effective row count using
      // the leaves' own selectivities directly: `maxLeafRows (1000) * combinedSelectivity (1.0 *
      // 0.01) = 10`, which is below `n0 (1000)`, so Yao's formula instead estimates
      // `100 * (1 - (1 - 10/1000)^(1000/100)) ~= 9.56` distinct `b` values in those 10 rows, for
      // the correct ratio of ~0.956 > 0.2 -- correctly not pushing.
      val nested = testRelation1.join(
        testRelation2.where($"y" === 1), joinType = Inner, condition = Some($"a" === $"x"))
      val originalQuery = nested
        .join(testRelation5, joinType = Inner, condition = Some($"b" === $"p"))
        .groupBy($"b")(sum($"c").as("sum_c"))
        .analyze

      comparePlans(Optimize.execute(originalQuery), ColumnPruning(originalQuery))
    }
  }
}
