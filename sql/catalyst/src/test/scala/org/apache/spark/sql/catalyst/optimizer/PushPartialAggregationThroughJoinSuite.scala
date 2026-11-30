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
import org.apache.spark.sql.catalyst.catalog.{InMemoryCatalog, SessionCatalog}
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Sum}
import org.apache.spark.sql.catalyst.optimizer.customAnalyze._
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.catalyst.statsEstimation.{StatsEstimationTestBase, StatsTestPlan}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, DecimalType, DoubleType, LongType}

// Custom Analyzer to exclude DecimalPrecision rule
object ExcludeDecimalPrecisionAnalyzer extends Analyzer(
    new SessionCatalog(new InMemoryCatalog, EmptyFunctionRegistry)) {
  override def resolver: Resolver = caseSensitiveResolution

  // TypeCoercion.CombinedTypeCoercionRule/AnsiTypeCoercion.AnsiCombinedTypeCoercionRule no longer
  // expose their component rule list, so it's reconstructed here (minus DecimalPrecision) from the
  // same component rules TypeCoercion.scala/AnsiTypeCoercion.scala themselves compose.
  private val typeCoercionRulesWithoutDecimalPrecision: List[TypeCoercionRule] =
    CollationTypeCasts ::
    TypeCoercion.InConversion ::
    TypeCoercion.PromoteStrings ::
    TypeCoercion.BooleanEquality ::
    TypeCoercion.FunctionArgumentConversion ::
    TypeCoercion.ConcatCoercion ::
    TypeCoercion.MapZipWithCoercion ::
    TypeCoercion.EltCoercion ::
    TypeCoercion.CaseWhenCoercion ::
    TypeCoercion.IfCoercion ::
    TypeCoercion.StackCoercion ::
    TypeCoercion.Division ::
    TypeCoercion.IntegralDivision ::
    TypeCoercion.ImplicitTypeCasts ::
    TypeCoercion.DateTimeOperations ::
    TypeCoercion.WindowFrameCoercion ::
    TypeCoercion.StringLiteralCoercion :: Nil

  private val ansiTypeCoercionRulesWithoutDecimalPrecision: List[TypeCoercionRule] =
    CollationTypeCasts ::
    AnsiTypeCoercion.InConversion ::
    AnsiTypeCoercion.PromoteStrings ::
    AnsiTypeCoercion.FunctionArgumentConversion ::
    AnsiTypeCoercion.ConcatCoercion ::
    AnsiTypeCoercion.MapZipWithCoercion ::
    AnsiTypeCoercion.EltCoercion ::
    AnsiTypeCoercion.CaseWhenCoercion ::
    AnsiTypeCoercion.IfCoercion ::
    AnsiTypeCoercion.StackCoercion ::
    AnsiTypeCoercion.Division ::
    AnsiTypeCoercion.IntegralDivision ::
    AnsiTypeCoercion.ImplicitTypeCasts ::
    AnsiTypeCoercion.DateTimeOperations ::
    AnsiTypeCoercion.WindowFrameCoercion ::
    AnsiTypeCoercion.GetDateFieldOperations :: Nil

  override def batches: Seq[Batch] = {
    super.batches.map { b =>
      val newRules = b.rules.map {
        case _: AnsiTypeCoercion.AnsiCombinedTypeCoercionRule =>
          new AnsiTypeCoercion.AnsiCombinedTypeCoercionRule(
            ansiTypeCoercionRulesWithoutDecimalPrecision)
        case _: TypeCoercion.CombinedTypeCoercionRule =>
          new TypeCoercion.CombinedTypeCoercionRule(typeCoercionRulesWithoutDecimalPrecision)
        case r => r
      }
      Batch(b.name, b.strategy, newRules: _*)
    }
  }
}

// Custom Analyzer to exclude DecimalPrecision rule
object customAnalyze { // scalastyle:ignore
  implicit class CustomDslLogicalPlan(val logicalPlan: LogicalPlan) {
    def analyzePlan: LogicalPlan = {
      val analyzed = ExcludeDecimalPrecisionAnalyzer.execute(logicalPlan)
      ExcludeDecimalPrecisionAnalyzer.checkAnalysis(analyzed)
      EliminateSubqueryAliases(analyzed)
    }
  }
}

class PushPartialAggregationThroughJoinSuite
  extends StatsEstimationTestBase with PlanTest with GivenWhenThen {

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

  private def partialAgg(
      groupingExpressions: Seq[Expression],
      aggregateExpressions: Seq[NamedExpression],
      child: LogicalPlan): Aggregate = {
    Aggregate(groupingExpressions, aggregateExpressions, child, hint = Some(PartialAggregateHint))
  }

  private def sumWithDataType(
      sum: Expression,
      ansiEnabled: Boolean = conf.ansiEnabled,
      dataType: Option[DataType] = None): AggregateExpression = {
    Sum(sum, NumericEvalContext(EvalMode.fromBoolean(ansiEnabled)), resultDataType = dataType)
      .toAggregateExpression()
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
          .groupBy($"b")(sumWithDataType($"_pushed_sum_c" * $"cnt", dataType = Some(LongType))
            .as("sum_c"))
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
          .groupBy($"b")(sumWithDataType($"c" * $"cnt", dataType = Some(LongType)).as("sum_c"))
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
          .groupBy($"y")(sumWithDataType($"z".cast(LongType) * $"cnt", dataType = Some(LongType))
            .as("sum_z"))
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

      val correctLeft = partialAgg(Seq($"a", $"b"), Seq($"a", $"b", count($"c").as("_pushed_count_c")),
        testRelation1.select($"a", $"b", $"c")).as("l")
      val correctRight = partialAgg(Seq($"x"), Seq($"x", count(1).as("cnt")),
        testRelation2.select($"x")).as("r")

      val correctAnswer = correctLeft.join(correctRight, joinType = Inner,
        condition = Some($"a" === $"x"))
        .select($"b", $"l._pushed_count_c", $"r.cnt")
        .groupBy($"b")(sumWithDataType($"l._pushed_count_c" * $"r.cnt",
          dataType = Some(LongType)).as("cnt"))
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
        .groupBy($"b")(sumWithDataType(
          If(IsNull($"c"), Literal(0L, LongType), Literal(1L, LongType)) * $"r.cnt",
          dataType = Some(LongType)).as("cnt"))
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
          .groupBy($"y")(sumWithDataType(
            If(IsNull($"z"), Literal(0L, LongType), Literal(1L, LongType)) * $"l.cnt",
            dataType = Some(LongType)).as("cnt"))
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
        Seq($"a", $"b", sumWithDataType($"c", dataType = Some(DoubleType)).as("_pushed_sum_c"),
          count($"c").as("_pushed_count_c")),
        testRelation1.select($"a", $"b", $"c")).as("l")
      val correctRight = partialAgg(Seq($"x"),
        Seq($"x", count(1).as("cnt")),
        testRelation2.select($"x")).as("r")
      val newAvg =
        Divide(sumWithDataType($"l._pushed_sum_c" * $"r.cnt".cast(DoubleType),
          dataType = Some(DoubleType)),
          sumWithDataType($"l._pushed_count_c" * $"r.cnt", dataType = Some(LongType))
            .cast(DoubleType),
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
        Divide(sumWithDataType($"l.c".cast(DoubleType) * $"r.cnt".cast(DoubleType),
          dataType = Some(DoubleType)),
          sumWithDataType(
            If(IsNull($"c"), Literal(0L, LongType), Literal(1L, LongType)) * $"r.cnt",
            dataType = Some(LongType)).cast(DoubleType),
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
        Divide(sumWithDataType($"r.z".cast(DoubleType) * $"l.cnt".cast(DoubleType),
          dataType = Some(DoubleType)),
          sumWithDataType(
            If(IsNull($"z"), Literal(0L, LongType), Literal(1L, LongType)) * $"l.cnt",
            dataType = Some(LongType)).cast(DoubleType),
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
        .groupBy($"b")(sumWithDataType(Literal(2).cast(LongType) * ($"l.cnt" * $"r.cnt"),
          dataType = Some(LongType)).as("sum_2"),
          sumWithDataType(CheckOverflow(Literal(BigDecimal("2.5")).cast(DecimalType(12, 1)) *
            ($"l.cnt" * $"r.cnt").cast(DecimalType(12, 1)), DecimalType(12, 1), !conf.ansiEnabled),
            conf.ansiEnabled, dataType = Some(DecimalType(12, 1))).as("sum_25"),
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

  test("Complex expressions between Aggregate and Join") {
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

  test("Decimal type sum") {
    Seq(true, false).foreach { ansiEnabled =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> s"$ansiEnabled") {
        val originalQuery = testRelation3
          .join(testRelation4, joinType = Inner, condition = Some($"a" === $"x"))
          .groupBy($"b")(sum($"c").as("sum_c"))
          .analyze

        val correctLeft = partialAgg(Seq($"a", $"b"),
          Seq($"a", $"b", sum($"c").as("_pushed_sum_c"), count($"c").as("_pushed_count_c")),
          testRelation3.select($"a", $"b", $"c")).as("l")
        val correctRight = partialAgg(Seq($"x"), Seq($"x", count(1).as("cnt")),
          testRelation4.select($"x")).as("r")

        val overflowed =
          max(org.apache.spark.sql.catalyst.expressions.And(Not(EqualTo($"l._pushed_count_c", Literal(0L))), IsNull($"_pushed_sum_c")))

        val correctAnswer =
          correctLeft.join(correctRight,
            joinType = Inner, condition = Some($"a" === $"x"))
            .select($"b", $"_pushed_sum_c", $"l._pushed_count_c", $"cnt")
            .groupBy($"b")(
              If(overflowed, Literal(null, DecimalType(27, 2)),
                sumWithDataType($"_pushed_sum_c" * $"cnt".cast(DecimalType.LongDecimal),
                  ansiEnabled,
                  Some(DecimalType(27, 2)))).as("sum_c"))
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
            .groupBy($"b")(sumWithDataType($"_pushed_count_c" * $"cnt", ansiEnabled, Some(LongType))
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
            sumWithDataType($"c", ansiEnabled, Some(DecimalType(27, 2))).as("_pushed_sum_c")),
          testRelation3.select($"a", $"b", $"c")).as("l")
        val correctRight = partialAgg(Seq($"x"), Seq($"x", count(1).as("cnt")),
          testRelation4.select($"x")).as("r")

        val context = originalQuery.analyzePlan.asInstanceOf[Aggregate]
          .aggregateExpressions
          .flatMap(_.collect { case average: Average => average }).head.getContextOrNull()

        val countSum = sumWithDataType($"l._pushed_count_c" * $"r.cnt", ansiEnabled,
          Some(LongType))
        val overflowed =
          max(org.apache.spark.sql.catalyst.expressions.And(Not(EqualTo($"l._pushed_count_c", Literal(0L))), IsNull($"_pushed_sum_c")))

        val correctAnswer =
          correctLeft.join(correctRight,
            joinType = Inner, condition = Some($"a" === $"x"))
            .select($"b", $"_pushed_sum_c", $"l._pushed_count_c", $"r.cnt")
            .groupBy($"b")(
              If(EqualTo(countSum, Literal(0L)),
                Literal(null, DecimalType(21, 6)),
                DecimalDivideWithOverflowCheck(
                  If(overflowed, Literal(null, DecimalType(27, 2)),
                    sumWithDataType(
                      $"_pushed_sum_c" * Cast($"r.cnt", DecimalType.LongDecimal),
                      ansiEnabled, Some(DecimalType(27, 2)))),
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
        .groupBy($"b")(sumWithDataType($"_pushed_sum_c" * $"cnt", dataType = Some(LongType)).as("sum_c"))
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
        .groupBy($"b")(sumWithDataType($"_pushed_sum_new_c" * $"cnt", dataType = Some(LongType))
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
        .groupBy($"a")(sumWithDataType($"_pushed_sum_c" * $"cnt", dataType = Some(LongType)).as("sum_c"))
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
        .groupBy()(sumWithDataType($"_pushed_sum_c" * $"cnt", dataType = Some(LongType))
          .as("sum_c"))
        .analyze

    comparePlans(Optimize.execute(originalQuery), correctAnswer)
  }
}
