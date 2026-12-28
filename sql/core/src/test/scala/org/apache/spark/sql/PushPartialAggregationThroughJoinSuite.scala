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

package org.apache.spark.sql

import org.apache.spark.SparkArithmeticException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{BloomFilterMightContain,
  DynamicPruningExpression, EqualNullSafe, KnownFloatingPointNormalized, Literal, RaiseError}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Count, MergeBuffer}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Join, LogicalPlan, PartialAggregate}
import org.apache.spark.sql.catalyst.util.resourceToString
import org.apache.spark.sql.execution.{FileSourceScanExec, FormattedMode, InSubqueryExec,
  ReusedSubqueryExec, SparkPlan, SubqueryBroadcastExec, SubqueryExec, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AdaptiveSparkPlanHelper,
  BroadcastQueryStageExec, QueryStageExec}
import org.apache.spark.sql.execution.aggregate.{BaseAggregateExec, HashAggregateExec,
  ObjectHashAggregateExec, SortAggregateExec}
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeLike, ENSURE_REQUIREMENTS,
  ReusedExchangeExec, ShuffleExchangeExec, ShuffleExchangeLike}
import org.apache.spark.sql.execution.joins.{BaseJoinExec, BroadcastHashJoinExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class PushPartialAggregationThroughJoinSuite extends QueryTest
  with SharedSparkSession
  with AdaptiveSparkPlanHelper
  with TPCDSSchema {
  import testImplicits._

  private def countPartialAggregates(plan: LogicalPlan): Int =
    plan.collect { case p: PartialAggregate => p }.size

  private def countPreShuffleDedupAggs(plan: SparkPlan): Int = {
    def unwrapCodegen(p: SparkPlan): SparkPlan = p match {
      case w: WholeStageCodegenExec => unwrapCodegen(w.child)
      case other => other
    }
    collect(plan) {
      case s: ShuffleExchangeExec => unwrapCodegen(s.child)
    }.collect {
      case a: HashAggregateExec
          if a.aggregateExpressions.isEmpty &&
            a.requiredChildDistributionExpressions.isEmpty &&
            a.logicalLink.isEmpty => a
    }.size
  }

  private def countMergeAggregates(plan: LogicalPlan): Int =
    plan.collect {
      case a: Aggregate if a.aggregateExpressions.exists(_.exists(_.isInstanceOf[MergeBuffer])) => a
    }.size

  private def withPushConf[T](
      ratio: Double = 1.0,
      ansi: Boolean = true,
      broadcastThreshold: Long = -1L,
      extra: Seq[(String, String)] = Nil)(f: => T): T = {
    withSQLConf(
      (Seq(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.PLAN_CHANGE_VALIDATION_NULLABILITY.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> s"$broadcastThreshold",
        SQLConf.ANSI_ENABLED.key -> s"$ansi",
        SQLConf.PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN_MAX_REDUCTION_RATIO.key ->
          s"$ratio") ++ extra): _*)(f)
  }

  private def saveAnalyzedTable(df: DataFrame, name: String): Unit = {
    df.write.format("parquet").saveAsTable(name)
    sql(s"ANALYZE TABLE $name COMPUTE STATISTICS FOR ALL COLUMNS")
  }

  private def runBaseline(
      query: String,
      ansi: Boolean = true,
      extra: Seq[(String, String)] = Nil): Array[Row] =
    withPushConf(ratio = -1.0, ansi = ansi, extra = extra) { sql(query).collect() }

  override protected def beforeAll(): Unit = {
    super.beforeAll()

    // Multi-partition Parquet tables with M:N duplicate join keys in `item` so PartialAggregate
    // runs across tasks and MergeBuffer merges partial buffers with/without multiplicity.
    sql("CREATE TABLE store_sales(ss_item_sk INT, ss_sales_price DECIMAL(38,4), " +
      "ss_net_paid DECIMAL(7,2), ss_quantity INT) USING parquet")
    sql("CREATE TABLE item(i_item_sk INT, i_brand_id INT) USING parquet")
    sql(
      """
        |INSERT INTO store_sales VALUES
        |  (1, 9999999999999999999999999999999999.6012, 10.50, 2),
        |  (1, 9999999999999999999999999999999999.9234, 20.25, 3),
        |  (1, 9999999999999999999999999999999999.2856, 30.00, 1),
        |  (2, 6874.6012, 12.10, 4), (2, 2828.9223, 15.20, 5),
        |  (2, 6067.6034, 18.30, 6), (2, 6067.6034, 18.30, 6), (2, null, null, null),
        |  (3, 999999999999999999999999999999999.2812, 100.00, 7),
        |  (3, 999999999999999999999999999999999.2823, 200.00, 8)
      """.stripMargin)
    sql(
      """
        |INSERT INTO item VALUES
        |  (1, 7003002), (1, 7003002),
        |  (2, 10002003), (2, 10002003), (2, 10002003),
        |  (3, 10002004), (3, 10002004), (3, 10002004), (3, 10002004)
      """.stripMargin)
    sql("ANALYZE TABLE store_sales COMPUTE STATISTICS FOR ALL COLUMNS")
    sql("ANALYZE TABLE item COMPUTE STATISTICS FOR ALL COLUMNS")

    // Shared fixture for overflow/TRY_SUM tests: `t_ovf` has an unmatched overflowing key (999,
    // joined only by `t_dim_match`) and a safe key (1) covering BIGINT, DECIMAL(38, 4), and
    // DECIMAL(10, 8).
    saveAnalyzedTable(sql(
      s"""
         |SELECT 999 AS k, 1 AS g, ${Long.MaxValue}L AS v,
         |       CAST(9999999999999999999999999999999999.0000 AS DECIMAL(38, 4)) AS d38,
         |       CAST(0.00000001 AS DECIMAL(10, 8)) AS d10
         |UNION ALL SELECT 999, 1, 1L,
         |       CAST(9999999999999999999999999999999999.0000 AS DECIMAL(38, 4)),
         |       CAST(0.00000002 AS DECIMAL(10, 8))
         |UNION ALL SELECT 1, 1, 10L, CAST(12.3400 AS DECIMAL(38, 4)),
         |       CAST(0.00000001 AS DECIMAL(10, 8))
         |UNION ALL SELECT 1, 1, 20L, CAST(56.7800 AS DECIMAL(38, 4)),
         |       CAST(0.00000002 AS DECIMAL(10, 8))
       """.stripMargin).repartition(2), "t_ovf")
    saveAnalyzedTable(Seq(1, 1, 1).toDF("k").repartition(2), "t_dim")
    saveAnalyzedTable(Seq(1, 1, 999, 999).toDF("k").repartition(2), "t_dim_match")
  }

  override protected def afterAll(): Unit = {
    try {
      Seq("store_sales", "item", "t_ovf", "t_dim", "t_dim_match").foreach { t =>
        sql(s"DROP TABLE IF EXISTS $t")
      }
    } finally {
      super.afterAll()
    }
  }

  test("SUM(DECIMAL(38, 4)) overflow and exact results in both ANSI and non-ANSI") {
    val q =
      """
        |SELECT item.i_brand_id, SUM(ss_sales_price)
        |FROM store_sales JOIN item ON store_sales.ss_item_sk = item.i_item_sk
        |GROUP BY item.i_brand_id
      """.stripMargin
    val expectedNonAnsi = Seq(
      Row(10002004, BigDecimal("7999999999999999999999999999999994.2540")),
      Row(10002003, BigDecimal("65516.1909")),
      Row(7003002, null))

    // Disabled (ratio = -1.0): rule must not insert any PartialAggregate or MergeBuffer.
    withPushConf(ratio = -1.0, ansi = false) {
      val df = sql(q)
      assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 0)
      assert(countMergeAggregates(df.queryExecution.optimizedPlan) === 0)
      checkAnswer(df, expectedNonAnsi)
    }

    // Enabled: single-sided push (ratio = 0.5) under both SMJ and expanding BHJ, plus dual-sided
    // push (ratio = 1.0), verified in both ANSI (overflow error) and non-ANSI (null on overflow).
    val configs = Seq(
      (-1L, 0.5, 1),
      (1000000000L, 0.5, 1),
      (-1L, 1.0, 2))
    for ((broadcastThreshold, ratio, expectedPartial) <- configs; ansi <- Seq(true, false)) {
      withPushConf(ratio = ratio, ansi = ansi, broadcastThreshold = broadcastThreshold) {
        val df = sql(q)
        assert(countPartialAggregates(df.queryExecution.optimizedPlan) === expectedPartial)
        assert(countMergeAggregates(df.queryExecution.optimizedPlan) === 1)

        if (ansi) {
          val error = intercept[SparkArithmeticException] { df.collect() }
          assert(error.getCondition === "ARITHMETIC_OVERFLOW")
        } else {
          checkAnswer(df, expectedNonAnsi)
        }
      }
    }
  }

  test("SUM/AVG DECIMAL(7, 2) via DecimalAggregates and global aggregates (non-empty and empty)") {
    val groupedQ =
      """
        |SELECT item.i_brand_id, SUM(ss_net_paid), AVG(ss_net_paid),
        |       SUM(ss_quantity), AVG(ss_quantity), COUNT(ss_quantity), COUNT(*),
        |       MIN(ss_net_paid), MAX(ss_net_paid)
        |FROM store_sales JOIN item ON store_sales.ss_item_sk = item.i_item_sk
        |GROUP BY item.i_brand_id
      """.stripMargin
    val globalQ =
      """
        |SELECT COUNT(*), COUNT(ss_quantity), SUM(ss_quantity), AVG(ss_quantity),
        |       SUM(ss_net_paid), SUM(2.5BD), MIN(ss_quantity), MAX(ss_quantity)
        |FROM store_sales JOIN item ON store_sales.ss_item_sk = item.i_item_sk
      """.stripMargin

    Seq(true, false).foreach { ansi =>
      val groupedBase = runBaseline(groupedQ, ansi = ansi)
      val globalBase = runBaseline(globalQ, ansi = ansi)
      withPushConf(ansi = ansi) {
        val df = sql(groupedQ)
        assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2)
        assert(countMergeAggregates(df.queryExecution.optimizedPlan) === 1)
        // COUNT output attributes preserve nullable = false.
        assert(!df.queryExecution.optimizedPlan.schema(5).nullable)
        assert(!df.queryExecution.optimizedPlan.schema(6).nullable)
        checkAnswer(df, groupedBase)

        val dfGlobal = sql(globalQ)
        assert(countPartialAggregates(dfGlobal.queryExecution.optimizedPlan) === 2)
        assert(countMergeAggregates(dfGlobal.queryExecution.optimizedPlan) === 1)
        checkAnswer(dfGlobal, globalBase)

        // Empty global aggregate: COUNT must be 0, SUM/AVG/MIN/MAX must be NULL.
        // Use a predicate that returns 0 rows at runtime while keeping CBO rowCount > 0 statically,
        // confirming the rule actually rewrites the plan before asserting empty-input defaults.
        val dfEmpty = sql(
          """
            |SELECT COUNT(*), COUNT(ss_quantity), SUM(ss_quantity), AVG(ss_quantity),
            |       SUM(ss_net_paid), MIN(ss_quantity), MAX(ss_quantity)
            |FROM store_sales JOIN item ON store_sales.ss_item_sk = item.i_item_sk
            |WHERE store_sales.ss_item_sk % 1000 = 999
          """.stripMargin)
        assert(countPartialAggregates(dfEmpty.queryExecution.optimizedPlan) === 2)
        assert(countMergeAggregates(dfEmpty.queryExecution.optimizedPlan) === 1)
        checkAnswer(dfEmpty, Row(0L, 0L, null, null, null, null, null) :: Nil)
      }
    }
  }

  test("Unmatched overflowing key never throws, and scale > 6 is never truncated, in codegen" +
      " or NO_CODEGEN") {
    val safeQ =
      """
        |SELECT g, SUM(v), SUM(d38), AVG(v), AVG(d38), SUM(d10), AVG(d10)
        |FROM t_ovf JOIN t_dim ON t_ovf.k = t_dim.k
        |GROUP BY g
      """.stripMargin
    val expectedSafe = Row(1, 90L, BigDecimal("207.3600"), 15.0,
      BigDecimal("34.56000000"), BigDecimal("0.00000009"), BigDecimal("0.000000015000"))

    // Unmatched overflowing key (k = 999) never throws in codegen or NO_CODEGEN, and
    // scale > 6 (DECIMAL(10, 8)) is never truncated in ANSI or non-ANSI.
    Seq(true, false).foreach { ansi =>
      withPushConf(ansi = ansi) {
        val df = sql(safeQ)
        assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2)
        checkAnswer(df, expectedSafe :: Nil)
      }
    }
    withPushConf(extra = Seq(
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
        SQLConf.CODEGEN_FACTORY_MODE.key -> "NO_CODEGEN")) {
      val df = sql(safeQ)
      assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2)
      checkAnswer(df, expectedSafe :: Nil)
    }
  }

  test("Matched overflowing key throws identical ANSI ARITHMETIC_OVERFLOW as baseline, in" +
      " codegen and NO_CODEGEN") {
    // Matched overflowing key (k = 999) throws identical ANSI ARITHMETIC_OVERFLOW as
    // baseline (verified under both codegen and NO_CODEGEN).
    val ovfLongQ = "SELECT g, SUM(v) FROM t_ovf JOIN t_dim_match ON t_ovf.k = t_dim_match.k " +
      "GROUP BY g"
    val ovfDecQ = "SELECT g, SUM(d38) FROM t_ovf JOIN t_dim_match ON t_ovf.k = t_dim_match.k " +
      "GROUP BY g"
    val noCodegen = Seq(
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
      SQLConf.CODEGEN_FACTORY_MODE.key -> "NO_CODEGEN")
    Seq(Nil, noCodegen).foreach { extraConf =>
      val eBase = withPushConf(ratio = -1.0, extra = extraConf) {
        intercept[SparkArithmeticException] { sql(ovfLongQ).collect() }
      }
      withPushConf(extra = extraConf) {
        val dfLong = sql(ovfLongQ)
        assert(countPartialAggregates(dfLong.queryExecution.optimizedPlan) === 2)
        val eLong = intercept[SparkArithmeticException] { dfLong.collect() }
        assert(eLong.getCondition === "ARITHMETIC_OVERFLOW")
        assert(eLong.getCondition === eBase.getCondition)
        assert(eLong.getSqlState === eBase.getSqlState)
        assert(eLong.getMessageParameters === eBase.getMessageParameters)
        // DeferredIntegralSum preserves the original SUM's origin into the deferred overflow
        // expression (baseline's lazy Sum update Add currently carries no QueryContext).
        assert(eLong.getQueryContext.length === 1)
        assert(eLong.getQueryContext.head.fragment() === "SUM(v)")

        val dfDec = sql(ovfDecQ)
        assert(countPartialAggregates(dfDec.queryExecution.optimizedPlan) === 2)
        assert(intercept[SparkArithmeticException](dfDec.collect()).getCondition ===
          "ARITHMETIC_OVERFLOW")
      }
    }
  }

  test("TRY_SUM(bigint) returns NULL and AVG(bigint) stays exact across ANSI and non-ANSI") {
    val expectedAvg = (Long.MaxValue.toDouble + 1.0 + 10.0 + 20.0) / 4.0
    Seq(true, false).foreach { ansi =>
      withPushConf(ansi = ansi) {
        val df = sql("SELECT g, TRY_SUM(v), AVG(v) FROM t_ovf JOIN t_dim_match " +
          "ON t_ovf.k = t_dim_match.k GROUP BY g")
        assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2)
        checkAnswer(df, Row(1, null, expectedAvg) :: Nil)
      }
    }
  }

  test("Empty cross/semi/anti joins and non-binary collation / float -0.0 partial dedup") {
    withTable("t_col1", "t_col2") {
      saveAnalyzedTable(sql("SELECT 1 AS k, 'a' COLLATE UTF8_LCASE AS s, -0.0D AS d " +
        "UNION ALL SELECT 1, 'A' COLLATE UTF8_LCASE, 0.0D").repartition(2), "t_col1")
      saveAnalyzedTable(Seq(1, 1).toDF("k").repartition(2), "t_col2")

      withPushConf() {
        // Runtime-empty pruned Parquet right side must NOT fabricate rows via 0-key
        // PartialAggregate (Parquet prevents `ConvertToLocalRelation` + `PropagateEmptyRelation`
        // from folding `WHERE i_item_sk = 999` away before physical dedup runs).
        val crossDf = sql("SELECT DISTINCT store_sales.ss_item_sk FROM store_sales CROSS JOIN " +
          "(SELECT * FROM item WHERE i_item_sk = 999)")
        checkAnswer(crossDf, Nil)
        // Only the left side has non-empty output keys and gets pre-shuffle dedup (if shuffled);
        // right side has empty output and is never deduplicated.
        assert(collect(crossDf.queryExecution.executedPlan) {
          case agg: HashAggregateExec
              if agg.aggregateExpressions.isEmpty && agg.groupingExpressions.isEmpty => agg
        }.isEmpty)

        val semiDf = sql("SELECT store_sales.ss_item_sk FROM store_sales LEFT SEMI JOIN " +
          "(SELECT * FROM item WHERE i_item_sk = 999) ON true")
        checkAnswer(semiDf, Nil)
        assert(countPreShuffleDedupAggs(semiDf.queryExecution.executedPlan) === 0)

        val antiDf = sql("SELECT DISTINCT store_sales.ss_item_sk FROM store_sales LEFT ANTI JOIN " +
          "(SELECT * FROM item WHERE i_item_sk = 999) ON true")
        checkAnswer(antiDf, Row(1) :: Row(2) :: Row(3) :: Nil)
        assert(countPreShuffleDedupAggs(antiDf.queryExecution.executedPlan) === 0)

        // Non-binary collation and float -0.0 must not be wrapped by physical pre-shuffle dedup,
        // while the exact Int right side (`t_col2`) DOES receive pre-shuffle dedup.
        val collationDf = sql("SELECT COUNT(DISTINCT ascii(t_col1.s)) FROM t_col1 JOIN t_col2 " +
          "ON t_col1.k = t_col2.k")
        checkAnswer(collationDf, Row(2L) :: Nil)
        assert(countPreShuffleDedupAggs(collationDf.queryExecution.executedPlan) === 1)

        val floatDf = sql("SELECT COUNT(DISTINCT CAST(t_col1.d AS STRING)) " +
          "FROM t_col1 JOIN t_col2 ON t_col1.k = t_col2.k")
        checkAnswer(floatDf, Row(2L) :: Nil)
        assert(countPreShuffleDedupAggs(floatDf.queryExecution.executedPlan) === 1)
      }
    }
  }

  test("Works with AQE, single-phase post-join aggregation, and Runtime Bloom Filter") {
    val groupByKeyQ =
      """
        |SELECT store_sales.ss_item_sk, SUM(ss_net_paid), COUNT(*)
        |FROM store_sales JOIN item ON store_sales.ss_item_sk = item.i_item_sk
        |GROUP BY store_sales.ss_item_sk
      """.stripMargin

    val groupByKeyBase = runBaseline(groupByKeyQ,
      extra = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true"))
    withPushConf(extra = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true")) {
      val dfGroupByKey = sql(groupByKeyQ)
      assert(countPartialAggregates(dfGroupByKey.queryExecution.optimizedPlan) === 2)
      checkAnswer(dfGroupByKey, groupByKeyBase)
      // Because GROUP BY matches the SMJ key, the post-join MergeBuffer aggregate runs in a
      // single physical phase without an extra shuffle (2 pre-join partials + 1 post-join agg).
      val aggs = collect(dfGroupByKey.queryExecution.executedPlan) {
        case a: BaseAggregateExec => a
      }
      assert(aggs.size === 3,
        s"expected 2 pre-join PartialAggregates + 1 post-join aggregate:\n" +
          s"${dfGroupByKey.queryExecution.executedPlan}")
    }

    // Runtime Bloom Filter sits below PartialAggregate so rows are filtered before hashing.
    withPushConf(extra = Seq(
      SQLConf.RUNTIME_BLOOM_FILTER_ENABLED.key -> "true",
      SQLConf.RUNTIME_BLOOM_FILTER_APPLICATION_SIDE_SCAN_SIZE_THRESHOLD.key -> "1")) {
      val dfBf = sql(
        """
          |SELECT item.i_brand_id, SUM(ss_net_paid)
          |FROM store_sales JOIN item ON store_sales.ss_item_sk = item.i_item_sk
          |WHERE item.i_brand_id = 10002003
          |GROUP BY item.i_brand_id
        """.stripMargin)
      val pas = dfBf.queryExecution.optimizedPlan.collect { case pa: PartialAggregate => pa }
      assert(pas.nonEmpty && pas.exists(_.child.exists(
        _.expressions.exists(_.exists(_.isInstanceOf[BloomFilterMightContain])))))
      checkAnswer(dfBf, Row(10002003, BigDecimal("191.70")) :: Nil)
      assert(collect(dfBf.queryExecution.executedPlan) {
        case s: SortAggregateExec => s
      }.isEmpty)
      assert(collect(dfBf.queryExecution.executedPlan) {
        case h: HashAggregateExec if h.requiredChildDistributionExpressions.isEmpty => h
      }.nonEmpty)
    }
  }

  test("Subqueries merged by MergeSubplans share a consistently pushed PartialAggregate") {
    // Two sibling non-correlated scalar subqueries computing different aggregates over the same
    // join. `OptimizeSubqueries` eagerly runs this rule on each subquery on its own, long before
    // `MergeSubplans` sees the main plan; this rule skips that early pass (see the `Subquery`
    // check in `apply`) and defers until the main plan's own "Partial Aggregation Optimization"
    // batch, after `MergeSubplans` has already merged both subqueries into one shared computation.
    // Pushing before that merge, independently per subquery, would make the two diverge and
    // leave `MergeSubplans` with nothing left to merge.
    val scalarQ =
      """
        |SELECT
        |  (SELECT SUM(ss_net_paid) FROM store_sales JOIN item
        |     ON store_sales.ss_item_sk = item.i_item_sk),
        |  (SELECT AVG(ss_quantity) FROM store_sales JOIN item
        |     ON store_sales.ss_item_sk = item.i_item_sk)
      """.stripMargin
    val base = runBaseline(scalarQ, extra = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"))
    withPushConf(extra = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")) {
      val df = sql(scalarQ)
      val optimized = df.queryExecution.optimizedPlan
      val subqueryPlans = optimized.subqueriesAll
      assert(subqueryPlans.size == 2, s"expected 2 subqueries, found ${subqueryPlans.size}")
      assert(subqueryPlans.forall(_.exists(_.isInstanceOf[PartialAggregate])),
        "MergeSubplans should let both merged subqueries share a pushed PartialAggregate")

      val subqueryIds = collectWithSubqueries(df.queryExecution.executedPlan) {
        case s: SubqueryExec => s.id
      }
      val reusedSubqueryIds = collectWithSubqueries(df.queryExecution.executedPlan) {
        case rs: ReusedSubqueryExec => rs.child.id
      }
      assert(subqueryIds.size == 1, "MergeSubplans should merge both subqueries into one")
      assert(reusedSubqueryIds.size == 1, "the merged subquery should be reused, not re-executed")
      checkAnswer(df, base)
    }
  }

  test("A standalone (unmerged) scalar subquery is still pushed by the main plan's pass") {
    // With nothing to merge it with, `MergeSubplans` leaves this lone subquery alone; it must
    // still get pushed by the explicit subquery traversal in the main plan's own batch (see the
    // `Subquery` check in `apply`), not only as a side effect of surviving `MergeSubplans`.
    val scalarQ =
      """
        |SELECT (SELECT SUM(ss_net_paid) FROM store_sales JOIN item
        |   ON store_sales.ss_item_sk = item.i_item_sk)
      """.stripMargin
    val base = runBaseline(scalarQ)
    withPushConf() {
      val df = sql(scalarQ)
      val optimized = df.queryExecution.optimizedPlan
      val subqueryPlans = optimized.subqueriesAll
      assert(subqueryPlans.size == 1, s"expected exactly 1 (unmerged) subquery: $optimized")
      assert(subqueryPlans.head.exists(_.isInstanceOf[PartialAggregate]),
        s"expected the lone subquery to still be pushed: $optimized")
      checkAnswer(df, base)
    }
  }

  test("Edge cases: float -0.0/0.0/NaN, collated keys, null-safe join, First/Last, dup group") {
    withTable("fp_fact", "fp_dim", "col_fact", "col_dim", "ns_fact", "ns_dim") {
      saveAnalyzedTable(Seq(
        (-0.0d, -0.0d, 10L), (0.0d, 0.0d, 20L), (Double.NaN, 1.0d, 30L), (1.0d, -0.0d, 40L),
        (0.0d, -0.0d, 5L), (Double.NaN, 1.0d, 15L)
      ).toDF("k", "g", "v").repartition(3), "fp_fact")
      saveAnalyzedTable(Seq(
        (0.0d, "z"), (0.0d, "z"), (Double.NaN, "n"), (Double.NaN, "n"), (1.0d, "o"), (1.0d, "o")
      ).toDF("k", "label").repartition(2), "fp_dim")
      saveAnalyzedTable(sql("SELECT 'a' COLLATE UTF8_LCASE AS k, 10L AS v " +
        "UNION ALL SELECT 'A' COLLATE UTF8_LCASE AS k, 20L AS v " +
        "UNION ALL SELECT 'b' COLLATE UTF8_LCASE AS k, 5L AS v").repartition(2), "col_fact")
      saveAnalyzedTable(sql("SELECT 'A' COLLATE UTF8_LCASE AS k, 1 AS d " +
        "UNION ALL SELECT 'A' COLLATE UTF8_LCASE AS k, 1 AS d " +
        "UNION ALL SELECT 'B' COLLATE UTF8_LCASE AS k, 2 AS d " +
        "UNION ALL SELECT 'B' COLLATE UTF8_LCASE AS k, 2 AS d").repartition(2), "col_dim")
      saveAnalyzedTable(Seq((None: Option[Int], None: Option[Int]), (None, Some(5)),
        (Some(1), Some(7)), (Some(1), Some(7))).toDF("k", "v").repartition(2), "ns_fact")
      saveAnalyzedTable(Seq((None: Option[Int], "null_key"), (None: Option[Int], "null_key"),
        (Some(1), "one"), (Some(1), "one")).toDF("k", "label").repartition(2), "ns_dim")

      val fpQ =
        """
          |SELECT fp_fact.g, CAST(fp_fact.g AS STRING), fp_dim.label, SUM(fp_fact.v)
          |FROM fp_fact JOIN fp_dim ON fp_fact.k = fp_dim.k
          |GROUP BY fp_fact.g, fp_fact.g, fp_dim.label
        """.stripMargin
      val fpBase = runBaseline(fpQ)
      val fpGroupKeyQ =
        "SELECT fp_fact.k, SUM(fp_fact.v) FROM fp_fact JOIN fp_dim ON fp_fact.k = fp_dim.k " +
          "GROUP BY fp_fact.k"
      val fpGroupKeyBase = runBaseline(fpGroupKeyQ)
      withPushConf(extra = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")) {
        val dfFp = sql(fpQ)
        assert(countPartialAggregates(dfFp.queryExecution.optimizedPlan) === 2)
        checkAnswer(dfFp, fpBase)

        // Float join key == GROUP BY key: keep `NormalizeNaNAndZero(k)` on the join so
        // `PartialAggregate` groups by a single key `k` (no duplicate `_pullout` or double
        // normalization) and never introduces more post-join shuffles than baseline.
        val dfFpKey = sql(fpGroupKeyQ)
        val fpKeyJoin = dfFpKey.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
        val leftPa = fpKeyJoin.left.asInstanceOf[PartialAggregate]
        assert(leftPa.groupingExpressions.size === 1 && leftPa.groupingExpressions.head.name == "k",
          s"expected single grouping key `k` without _pullout duplicate: $leftPa")
        assert(fpKeyJoin.condition.exists(
          _.exists(_.isInstanceOf[KnownFloatingPointNormalized])))
        checkAnswer(dfFpKey, fpGroupKeyBase)

        def postJoinShuffles(df: DataFrame): Int = {
          val plan = df.queryExecution.executedPlan
          val join = collectFirst(plan) { case j: BaseJoinExec => j }.get
          collect(plan) { case e: ShuffleExchangeLike => e }.size -
            collect(join) { case e: ShuffleExchangeLike => e }.size
        }
        val pushedShuffles = postJoinShuffles(dfFpKey)
        val baseShuffles = withSQLConf(
          SQLConf.PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN_MAX_REDUCTION_RATIO.key -> "0.0") {
          postJoinShuffles(sql(fpGroupKeyQ))
        }
        assert(pushedShuffles === baseShuffles)

        val dfCol = sql("SELECT col_dim.d, SUM(col_fact.v), COUNT(*) FROM col_fact JOIN col_dim " +
          "ON col_fact.k = col_dim.k GROUP BY col_dim.d")
        assert(countPartialAggregates(dfCol.queryExecution.optimizedPlan) === 2)
        checkAnswer(dfCol, Seq(Row(1, 60L, 4L), Row(2, 10L, 2L)))

        val dfNs = sql(
          """
            |SELECT ns_dim.label,
            |       FIRST(ns_fact.v, true), LAST(ns_fact.v, true),
            |       FIRST(ns_fact.v, false), LAST(ns_fact.v, false), COUNT(*)
            |FROM ns_fact JOIN ns_dim ON ns_fact.k <=> ns_dim.k
            |GROUP BY ns_dim.label
          """.stripMargin)
        assert(countPartialAggregates(dfNs.queryExecution.optimizedPlan) === 2)
        val rows = dfNs.collect().map(r => r.getString(0) -> r).toMap
        assert(rows("null_key").getInt(1) === 5 && rows("null_key").getInt(2) === 5)
        assert(rows("null_key").isNullAt(3) || rows("null_key").getInt(3) === 5)
        assert(rows("null_key").isNullAt(4) || rows("null_key").getInt(4) === 5)
        assert(rows("null_key").getLong(5) === 4L)
        assert(rows("one") === Row("one", 7, 7, 7, 7, 4L))
      }
    }
  }

  test("Opposite non-agg side pushdown (Q24a/b pattern) with multiplicity scaling and overflow") {
    withTable("q24_fact", "q24_addr") {
      sql("CREATE TABLE q24_fact(id INT, zip STRING, country STRING, net_paid DECIMAL(7, 2), " +
        "big_dec DECIMAL(38, 4), fine_dec DECIMAL(10, 8), qty BIGINT) USING parquet")
      sql("CREATE TABLE q24_addr(ca_zip STRING, ca_country STRING, ca_state STRING) USING parquet")
      sql(
        """
          |INSERT INTO q24_fact VALUES
          |  (1, '10001', 'US', 10.25, 100.1234, 0.00000003, 5),
          |  (2, '10001', 'US', null,  null,     null,       null),
          |  (3, '20002', 'CA', 20.50, 200.5000, 0.00000007, 10),
          |  (4, '99999', 'ZZ', 1.00,  9999999999999999999999999999999999.0000, 1.00000000,
          |    9223372036854775807)
        """.stripMargin)
      val addrRows = Seq.fill(10)("('10001', 'us', 'NY')") ++ Seq.fill(6)("('20002', 'ca', 'ON')")
      sql(s"INSERT INTO q24_addr VALUES ${addrRows.mkString(", ")}")
      sql("ANALYZE TABLE q24_fact COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE q24_addr COMPUTE STATISTICS FOR ALL COLUMNS")

      val query =
        """
          |SELECT f.id, a.ca_state,
          |       SUM(f.net_paid), AVG(f.net_paid), SUM(f.big_dec), AVG(f.big_dec),
          |       SUM(f.fine_dec),
          |       SUM(f.qty), TRY_SUM(f.qty), AVG(f.qty), COUNT(f.qty), COUNT(*),
          |       MIN(f.qty), MAX(f.qty), FIRST(f.qty, true), LAST(f.qty, true)
          |FROM q24_fact f
          |JOIN q24_addr a ON f.zip = a.ca_zip AND f.country = UPPER(a.ca_country)
          |GROUP BY f.id, a.ca_state
        """.stripMargin

      Seq((true, true), (false, false)).foreach { case (ansi, wholeStage) =>
        val base = runBaseline(query, ansi = ansi)
        withPushConf(ratio = 0.5, ansi = ansi,
          extra = Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> s"$wholeStage")) {
          val df = sql(query)
          val joinNode = df.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
          assert(!joinNode.left.isInstanceOf[PartialAggregate])
          assert(joinNode.right.isInstanceOf[PartialAggregate])
          checkAnswer(df, base)
        }
      }

      // Match overflowing row (zip = '99999') with 4 duplicates: sum * 4 throws ANSI overflow.
      sql("INSERT INTO q24_addr VALUES " + Seq.fill(4)("('99999', 'zz', 'XX')").mkString(", "))
      sql("ANALYZE TABLE q24_addr COMPUTE STATISTICS FOR ALL COLUMNS")
      withPushConf(ratio = 0.5) {
        Seq("SUM(f.qty)", "SUM(f.big_dec)").foreach { agg =>
          val df = sql(s"SELECT f.id, a.ca_state, $agg FROM q24_fact f JOIN q24_addr a " +
            "ON f.zip = a.ca_zip AND f.country = UPPER(a.ca_country) GROUP BY f.id, a.ca_state")
          assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 1)
          assert(intercept[SparkArithmeticException](df.collect()).getCondition ===
            "ARITHMETIC_OVERFLOW")
        }
        val dfTry = sql("SELECT f.id, a.ca_state, TRY_SUM(f.qty) FROM q24_fact f JOIN q24_addr a " +
          "ON f.zip = a.ca_zip AND f.country = UPPER(a.ca_country) GROUP BY f.id, a.ca_state")
        checkAnswer(dfTry, Seq(
          Row(1, "NY", 50L), Row(2, "NY", null), Row(3, "ON", 60L), Row(4, "XX", null)))
      }
    }
  }

  test("Opposite non-agg side: NOT NULL buffers, DOUBLE scaling, 128-bit cancel, non-null COUNT") {
    // Literal-derived columns produce truly non-nullable attributes (unlike CREATE TABLE NOT NULL),
    // exercising the non-nullable `MergeBuffer.fromSingleRow` branches, DOUBLE scaling, 128-bit
    // opposite-side cancelling (+6e18 * 10 + -6e18 * 10 = 0), and non-nullable COUNT arg skipping.
    withTempView("nn_fact", "nn_addr", "nn_big") {
      sql(
        s"""
           |SELECT 1 AS id, '10001' AS zip, CAST(10.25 AS DECIMAL(7, 2)) AS net_paid,
           |       CAST(10.25 AS DECIMAL(20, 2)) AS wide_dec, 5L AS qty, 8.0D AS amt,
           |       CAST(NULL AS INT) AS nb, ${Long.MaxValue}L AS x, 1L AS y
           |UNION ALL SELECT 2, '10001', CAST(-20.50 AS DECIMAL(7, 2)),
           |       CAST(-20.50 AS DECIMAL(20, 2)), -3L, 4.0D, 20, 5L, 6L
           |UNION ALL SELECT 3, '20002', CAST(30.75 AS DECIMAL(7, 2)),
           |       CAST(30.75 AS DECIMAL(20, 2)), 7L, 16.0D, CAST(NULL AS INT), 7L, 8L
         """.stripMargin).repartition(2).createOrReplaceTempView("nn_fact")
      val addrRows = (Seq.fill(10)("'10001'") ++ Seq.fill(6)("'20002'"))
        .map(z => s"SELECT $z AS ca_zip").mkString(" UNION ALL ")
      sql(addrRows).repartition(2).createOrReplaceTempView("nn_addr")
      assert(spark.table("nn_fact").schema.filterNot(_.name == "nb").forall(!_.nullable))
      spark.catalog.cacheTable("nn_fact")
      spark.catalog.cacheTable("nn_addr")
      sql("ANALYZE TABLE nn_fact COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE nn_addr COMPUTE STATISTICS FOR ALL COLUMNS")

      val query =
        """
          |SELECT f.id, SUM(f.net_paid), AVG(f.net_paid), SUM(f.wide_dec), AVG(f.wide_dec),
          |       SUM(f.qty), COUNT(f.qty), COUNT(f.qty, f.nb), COUNT(f.nb, f.x + f.y), SUM(f.amt)
          |FROM nn_fact f JOIN nn_addr a ON f.zip = a.ca_zip
          |GROUP BY f.id
        """.stripMargin
      val base = runBaseline(query)
      withPushConf(ratio = 0.5) {
        val df = sql(query)
        val joinNode = df.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
        assert(!joinNode.left.isInstanceOf[PartialAggregate])
        assert(joinNode.right.isInstanceOf[PartialAggregate])
        checkAnswer(df, base)
      }

      // Opposite-side 128-bit cancelling: (+6e18) * 10 + (-6e18) * 10 = 0L without false overflow.
      val fillerRows = (1 to 8).map(i => s"SELECT 1 AS gid, 'filler$i' AS zip, 1L AS qty")
      sql((Seq(
        "SELECT 1 AS gid, '10001' AS zip, 6000000000000000000L AS qty",
        "SELECT 1, '10001', -6000000000000000000L") ++ fillerRows).mkString(" UNION ALL "))
        .repartition(2).createOrReplaceTempView("nn_big")
      spark.catalog.cacheTable("nn_big")
      sql("ANALYZE TABLE nn_big COMPUTE STATISTICS FOR ALL COLUMNS")
      Seq(true, false).foreach { wholeStage =>
        withPushConf(ratio = 0.5,
          extra = Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> s"$wholeStage")) {
          val dfBig = sql("SELECT f.gid, SUM(f.qty), TRY_SUM(f.qty) FROM nn_big f " +
            "JOIN nn_addr a ON f.zip = a.ca_zip GROUP BY f.gid")
          val joinNode = dfBig.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
          assert(!joinNode.left.isInstanceOf[PartialAggregate])
          assert(joinNode.right.isInstanceOf[PartialAggregate])
          checkAnswer(dfBig, Row(1, 0L, 0L) :: Nil)
        }
      }
    }
  }

  test("Dual-sided pushdown with two-sided aggregates and asymmetric self-join") {
    withTable("ds_left", "ds_right") {
      saveAnalyzedTable(spark.range(0, 300, 1, 6).selectExpr("(id % 10) as k", "(id % 4) as gl",
        "CASE WHEN id % 9 = 0 THEN NULL ELSE cast(id as bigint) END as vl",
        "cast((id % 50) / 100.0 as decimal(7, 2)) as dl"), "ds_left")
      saveAnalyzedTable(spark.range(0, 200, 1, 4).selectExpr("(id % 10) as k", "(id % 3) as gr",
        "CASE WHEN id % 7 = 0 THEN NULL ELSE cast(id as bigint) END as vr",
        "cast((id % 40) / 100.0 as decimal(10, 8)) as dr"), "ds_right")

      val dualQ =
        """
          |SELECT l.gl, r.gr, SUM(l.vl), SUM(r.vr), AVG(l.vl), AVG(r.vr),
          |       SUM(l.dl), SUM(r.dr), COUNT(l.vl), COUNT(r.vr), COUNT(*),
          |       MIN(l.vl), MAX(r.vr)
          |FROM ds_left l JOIN ds_right r ON l.k = r.k
          |GROUP BY l.gl, r.gr
        """.stripMargin
      val base = runBaseline(dualQ)
      Seq((true, false, true), (true, true, true), (false, false, false), (false, true, false))
        .foreach { case (aqe, bypass, ansi) =>
          withPushConf(ansi = ansi, extra = Seq(
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> s"$aqe",
            SQLConf.BYPASS_PARTIAL_AGGREGATION.key -> s"$bypass")) {
            val df = sql(dualQ)
            assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2)
            assert(countMergeAggregates(df.queryExecution.optimizedPlan) === 1)
            checkAnswer(df, base)
          }
        }

      // Asymmetric self-join: SUM on one side vs MAX on the other pushes both independently.
      val selfJoinQ =
        "SELECT a.k, SUM(a.vl), MAX(b.vl) FROM ds_left a JOIN ds_left b ON a.k = b.k GROUP BY a.k"
      val selfBase = runBaseline(selfJoinQ)
      withPushConf() {
        val df = sql(selfJoinQ)
        assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2)
        checkAnswer(df, selfBase)
      }
    }
  }

  test("128-bit DeferredIntegralSum prevents false intermediate overflow on cancelling sums") {
    withTable("c128_fact", "c128_dim", "c128_neg_f", "c128_neg_d") {
      saveAnalyzedTable(Seq(
        (1, 1, Long.MaxValue), (1, 1, 1L), (1, 1, 0L), (2, 1, -1L), (2, 1, 0L),
        (3, 2, Long.MinValue), (3, 2, -1L), (3, 2, 0L), (4, 2, 1L), (4, 2, 0L),
        (5, 3, Long.MaxValue), (5, 3, 0L), (6, 3, Long.MinValue), (6, 3, 0L)
      ).toDF("k", "g", "v").repartition(2), "c128_fact")
      saveAnalyzedTable(Seq((1, 1), (2, 1), (3, 1), (4, 1), (5, 1), (5, 1), (6, 1), (6, 1))
        .toDF("k", "d").repartition(2), "c128_dim")
      saveAnalyzedTable(Seq((1, Long.MinValue), (1, -1L)).toDF("k", "v").repartition(2),
        "c128_neg_f")
      saveAnalyzedTable(Seq(1, 1).toDF("k").repartition(2), "c128_neg_d")

      Seq(true, false).foreach { wholeStage =>
        withPushConf(extra = Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> s"$wholeStage")) {
          val df = sql("SELECT f.g, SUM(f.v), TRY_SUM(f.v) FROM c128_fact f JOIN c128_dim d " +
            "ON f.k = d.k GROUP BY f.g")
          assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2)
          assert(collect(df.queryExecution.executedPlan) {
            case s: SortAggregateExec => s
          }.isEmpty)
          checkAnswer(df, Seq(
            Row(1, Long.MaxValue, Long.MaxValue),
            Row(2, Long.MinValue, Long.MinValue),
            Row(3, -2L, -2L)))
        }
      }

      // Genuine negative overflow (Long.MinValue - 1) still overflows in ANSI & TRY_SUM.
      withPushConf() {
        val dfNegOvf = sql("SELECT d.k, SUM(f.v) FROM c128_neg_f f JOIN c128_neg_d d " +
          "ON f.k = d.k GROUP BY d.k")
        assert(countPartialAggregates(dfNegOvf.queryExecution.optimizedPlan) === 2)
        assert(intercept[SparkArithmeticException](dfNegOvf.collect()).getCondition ===
          "ARITHMETIC_OVERFLOW")

        val dfNegTry = sql("SELECT d.k, TRY_SUM(f.v) FROM c128_neg_f f JOIN c128_neg_d d " +
          "ON f.k = d.k GROUP BY d.k")
        checkAnswer(dfNegTry, Row(1, null) :: Nil)
      }
    }
  }

  test("Correlated scalar subquery COUNT and CTE self-join") {
    withTable("sq_outer", "sq_a", "sq_b") {
      saveAnalyzedTable(Seq(1, 999).toDF("k").repartition(2), "sq_outer")
      saveAnalyzedTable(Seq((1, 1, 10L), (1, 1, 20L)).toDF("k", "g", "v").repartition(2), "sq_a")
      saveAnalyzedTable(Seq((1, 100), (1, 100)).toDF("k", "d").repartition(2), "sq_b")

      // 1. Correlated scalar subquery COUNT bug: unmatched outer row (999) must yield 0, not NULL.
      // Disable nullability validation here because pre-existing RewriteCorrelatedScalarSubquery
      // does not widen aggValRef nullability across its LeftOuter join.
      Seq("false", "true").foreach { preventFolding =>
        withPushConf(extra = Seq(
          SQLConf.PLAN_CHANGE_VALIDATION_NULLABILITY.key -> "false",
          SQLConf.DECORRELATE_SUBQUERY_PREVENT_CONSTANT_FOLDING_FOR_COUNT_BUG.key ->
            preventFolding)) {
          val df = sql("SELECT o.k, (SELECT COUNT(*) FROM sq_a JOIN sq_b ON sq_a.k = sq_b.k " +
            "WHERE sq_a.g = o.k) AS cnt FROM sq_outer o")
          // Confirm the rule actually fires (rather than this assertion passing vacuously on the
          // un-rewritten base plan) before trusting the COUNT-bug-default (0, not NULL) result.
          assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2)
          assert(countMergeAggregates(df.queryExecution.optimizedPlan) === 1)
          checkAnswer(df, Seq(Row(1, 4L), Row(999, 0L)))
        }
      }

      // 2. A MATERIALIZED CTE is never inlined: ReplaceCTERefWithRepartition resolves its second
      //    reference via DeduplicateRelations.deduplicateRight, which copies the (already pushed)
      //    CTE body verbatim -- exercising the PartialAggregate case that renews bufferAttributes
      //    exprIds so the two copies of the same PartialAggregate never collide.
      withPushConf() {
        val dfCteMat = sql(
          """
            |WITH c AS MATERIALIZED (
            |  SELECT sq_a.g, SUM(sq_a.v) AS s, COUNT(*) AS cnt
            |  FROM sq_a JOIN sq_b ON sq_a.k = sq_b.k GROUP BY sq_a.g
            |)
            |SELECT c1.g, c1.s, c2.s, c1.cnt + c2.cnt FROM c c1 JOIN c c2 ON c1.g = c2.g
          """.stripMargin)
        val partialAggs = dfCteMat.queryExecution.optimizedPlan.collect {
          case pa: PartialAggregate => pa
        }
        assert(partialAggs.size === 4, s"expected 4 PartialAggregates, found $partialAggs")
        val allBufferIds = partialAggs.flatMap(_.bufferAttributes.map(_.exprId))
        assert(allBufferIds.nonEmpty && allBufferIds.distinct.size === allBufferIds.size,
          s"MATERIALIZED CTE copies must not share PartialAggregate buffer attribute IDs:" +
            s" $allBufferIds")
        checkAnswer(dfCteMat, Row(1, 60L, 60L, 8L) :: Nil)
      }
    }
  }

  test("AVG(DECIMAL) overflow, non-ANSI BIGINT wrap, COUNT(a,b), and SortAgg fallback") {
    withTable("ex_fact", "ex_dim") {
      saveAnalyzedTable(sql(
        s"""
           |SELECT 1 AS k, 1 AS g, 'z' AS s, 1 AS a, CAST(NULL AS INT) AS b,
           |       ${Long.MaxValue}L AS v,
           |       CAST(6000000000000000000000000000000000.0000 AS DECIMAL(38, 4)) AS d38
           |UNION ALL SELECT 1, 1, 'a', 2, 3, 5L,
           |       CAST(6000000000000000000000000000000000.0000 AS DECIMAL(38, 4))
           |UNION ALL SELECT 2, 2, 'm', 4, 5, 10L, CAST(100.2500 AS DECIMAL(38, 4))
         """.stripMargin).repartition(2), "ex_fact")
      saveAnalyzedTable(Seq((1, 10), (1, 10), (2, 20), (2, 20))
        .toDF("k", "d").repartition(2), "ex_dim")

      // 1. AVG(DECIMAL(38, 4)) overflow with multiplicity m = 2: ANSI throws, non-ANSI & TRY null.
      val avgDecQ = "SELECT d.d, AVG(f.d38), TRY_AVG(f.d38) FROM ex_fact f JOIN ex_dim d " +
        "ON f.k = d.k GROUP BY d.d"
      withPushConf() {
        val dfAnsi = sql(avgDecQ)
        assert(countPartialAggregates(dfAnsi.queryExecution.optimizedPlan) === 2)
        assert(intercept[SparkArithmeticException](dfAnsi.collect()).getCondition ===
          "ARITHMETIC_OVERFLOW")

        val dfTryAnsi = sql("SELECT d.d, TRY_AVG(f.d38) FROM ex_fact f JOIN ex_dim d " +
          "ON f.k = d.k GROUP BY d.d")
        assert(countPartialAggregates(dfTryAnsi.queryExecution.optimizedPlan) === 2)
        checkAnswer(dfTryAnsi, Seq(Row(10, null), Row(20, BigDecimal("100.25000000"))))
      }
      withPushConf(ansi = false) {
        val dfNonAnsi = sql(avgDecQ)
        assert(countPartialAggregates(dfNonAnsi.queryExecution.optimizedPlan) === 2)
        checkAnswer(dfNonAnsi, Seq(
          Row(10, null, null), Row(20, BigDecimal("100.25000000"), BigDecimal("100.25000000"))))
      }

      // 2. Non-ANSI BIGINT wrap + multi-col COUNT(a, b) + MIN(string) forcing SortAgg on merge
      //    while avoiding SortAggregateExec fallback below the join on the left side.
      val mixedQ = "SELECT d.d, SUM(f.v), COUNT(f.a, f.b), MIN(f.s) FROM ex_fact f JOIN ex_dim d " +
        "ON f.k = d.k GROUP BY d.d"
      val mixedBase = runBaseline(mixedQ, ansi = false)
      withPushConf(ansi = false) {
        val dfMixed = sql(mixedQ)
        val joinNode = dfMixed.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
        assert(!joinNode.left.isInstanceOf[PartialAggregate])
        assert(joinNode.right.isInstanceOf[PartialAggregate])
        checkAnswer(dfMixed, mixedBase)
        assert(collect(dfMixed.queryExecution.executedPlan) {
          case s: SortAggregateExec => s
        }.nonEmpty)
        assert(collect(dfMixed.queryExecution.executedPlan) {
          case j: BaseJoinExec => collect(j) { case s: SortAggregateExec => s }
        }.flatten.isEmpty)
      }
    }
  }

  test("Wide 25-SUM WSCG stress test") {
    withTable("w25_fact", "w25_dim") {
      saveAnalyzedTable(Seq((2, 4, 10L), (2, 12, 20L), (2, 25, 30L))
        .toDF("k", "a", "v").repartition(2), "w25_fact")
      saveAnalyzedTable(Seq((2, 20), (2, 20))
        .toDF("k", "d").repartition(2), "w25_dim")

      val sumCols = (1 to 25).map(i => s"SUM(CASE WHEN f.a >= $i THEN f.v ELSE 0L END) AS s$i")
      val wideQ = s"SELECT d.d, ${sumCols.mkString(", ")} FROM w25_fact f JOIN w25_dim d " +
        "ON f.k = d.k GROUP BY d.d"
      val wideBase = runBaseline(wideQ)
      withPushConf(extra = Seq(
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
        SQLConf.CODEGEN_FACTORY_MODE.key -> "CODEGEN_ONLY")) {
        val dfWide = sql(wideQ)
        assert(countPartialAggregates(dfWide.queryExecution.optimizedPlan) === 2)
        checkAnswer(dfWide, wideBase)
      }
    }
  }

  test("LeftSemi, LeftAnti, and NOT IN right-side deduplication") {
    withTempView("ni_l", "ni_r_null", "ni_r_nonnull") {
      withTable("ni_r_empty") {
        Seq((Some(1), Some(10), 100), (Some(2), Some(20), 200),
          (Some(3), Some(30), 300), (Some(4), Some(99), 500), (None, Some(40), 400))
          .toDF("k1", "k2", "v").repartition(2).createOrReplaceTempView("ni_l")
        (Seq.fill(4)((Some(1), Some(10))) ++ Seq.fill(4)((Some(2), Some(20))) ++
            Seq.fill(2)((None: Option[Int], Some(30))))
          .toDF("k1", "k2").repartition(2).createOrReplaceTempView("ni_r_null")
        saveAnalyzedTable(Seq.empty[(Option[Int], Option[Int])]
          .toDF("k1", "k2").repartition(2), "ni_r_empty")
        (Seq.fill(4)((Some(1), Some(10))) ++ Seq.fill(4)((Some(2), Some(20))))
          .toDF("k1", "k2").repartition(2).createOrReplaceTempView("ni_r_nonnull")

        val naaExtra = Seq(SQLConf.NULL_AWARE_ANTI_JOIN_BROADCAST_THRESHOLD.key -> "0")
        withPushConf(ratio = 1.0, extra = naaExtra) {
          val semiDf = sql("SELECT l.k1, l.v FROM ni_l l LEFT SEMI JOIN ni_r_null r ON l.k1 = r.k1")
          checkAnswer(semiDf, Seq(Row(1, 100), Row(2, 200)))
          assert(countPreShuffleDedupAggs(semiDf.queryExecution.executedPlan) === 1)

          val antiDf = sql("SELECT l.k1, l.v FROM ni_l l LEFT ANTI JOIN ni_r_null r ON l.k1 = r.k1")
          checkAnswer(antiDf, Seq(Row(3, 300), Row(4, 500), Row(null, 400)))
          assert(countPreShuffleDedupAggs(antiDf.queryExecution.executedPlan) === 1)
        }
        Seq("ni_r_null", "ni_r_empty", "ni_r_nonnull").foreach { rightTbl =>
          Seq(
            s"SELECT k1, v FROM ni_l WHERE k1 NOT IN (SELECT k1 FROM $rightTbl)",
            s"SELECT k1, k2, v FROM ni_l WHERE (k1, k2) NOT IN (SELECT k1, k2 FROM $rightTbl)"
          ).foreach { q =>
            val base = runBaseline(q, extra = naaExtra)
            withPushConf(ratio = 1.0, extra = naaExtra) {
              val df = sql(q)
              // Non-equi NOT IN plans as BroadcastNestedLoopJoin (no ENSURE_REQUIREMENTS shuffle).
              assert(countPreShuffleDedupAggs(df.queryExecution.executedPlan) === 0)
              checkAnswer(df, base)
            }
          }
        }
      }
    }
  }

  test("ANSI overflow-free arithmetic pushdown (Q23/Q11/Q4) and unsafe expression rejection") {
    withTable("arith_fact", "arith_dim", "arith_err_d") {
      saveAnalyzedTable(sql(
        s"""
           |SELECT 1 AS k, 3 AS qty, CAST(10.50 AS DECIMAL(7, 2)) AS price,
           |       CAST(4.00 AS DECIMAL(7, 2)) AS cost, CAST(1.25 AS DECIMAL(7, 2)) AS disc,
           |       8.0D AS dbl, CAST(100 AS DECIMAL(38, 0)) AS big38
           |UNION ALL SELECT 1, 5, CAST(20.00 AS DECIMAL(7, 2)), CAST(7.50 AS DECIMAL(7, 2)),
           |       CAST(2.50 AS DECIMAL(7, 2)), 4.0D, CAST(200 AS DECIMAL(38, 0))
           |UNION ALL SELECT 999, ${Int.MaxValue}, CAST(99999.99 AS DECIMAL(7, 2)),
           |       CAST(99999.99 AS DECIMAL(7, 2)), CAST(99999.99 AS DECIMAL(7, 2)),
           |       1.0D, CAST(99999999999999999999999999999999999999 AS DECIMAL(38, 0))
         """.stripMargin).repartition(2), "arith_fact")
      saveAnalyzedTable(Seq(1, 1, 2, 2, 3, 4).toDF("k").repartition(2), "arith_dim")
      saveAnalyzedTable(Seq(2, 2, 3, 3).toDF("k").repartition(2), "arith_err_d")

      val safeQ =
        """
          |SELECT d.k, SUM(f.qty * f.price), SUM(f.price - f.disc),
          |       SUM(f.price + f.cost + f.disc),
          |       SUM((((f.price - f.cost) - f.disc) + f.price) / 2), SUM(f.dbl / 2.0)
          |FROM arith_fact f JOIN arith_dim d ON f.k = d.k
          |GROUP BY d.k
        """.stripMargin
      val safeBase = runBaseline(safeQ)
      withPushConf(ratio = 1.0) {
        val df = sql(safeQ)
        assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2)
        checkAnswer(df, safeBase)

        // Overflowing decimal add on unmatched key (k = 999) and zero-ref throwing agg must not
        // evaluate on unmatched rows under ANSI mode.
        val ovfQ = "SELECT d.k, SUM(f.big38 + f.big38) FROM arith_fact f " +
          "JOIN arith_dim d ON f.k = d.k GROUP BY d.k"
        val dfOvf = sql(ovfQ)
        assert(!dfOvf.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
          .left.isInstanceOf[PartialAggregate])
        checkAnswer(dfOvf, runBaseline(ovfQ))

        // Zero-ref throwing aggregate stays above the join so unmatched rows never throw even
        // when both join sides are partially aggregated with `partial_count(1)`.
        val dfErr = sql("SELECT d.k, COUNT(raise_error('boom')) FROM arith_fact f " +
          "JOIN arith_err_d d ON f.k = d.k GROUP BY d.k")
        val errPas = dfErr.queryExecution.optimizedPlan.collect { case pa: PartialAggregate => pa }
        assert(errPas.size === 2)
        assert(!errPas.exists(_.exists(_.expressions.exists(_.exists(_.isInstanceOf[RaiseError])))))
        checkAnswer(dfErr, Nil)
      }
    }
  }

  private def assertReusedDppBroadcast(df: DataFrame, aqe: Boolean): Unit = {
    // Under AQE, the executed plan only reaches its final shape -- with the DPP subquery
    // resolved to a reused broadcast rather than left as `SubqueryAdaptiveBroadcast` -- once
    // the query has actually run.
    df.collect()
    val plan = df.queryExecution.executedPlan
    val dpExprs = collect(plan) {
      case s: FileSourceScanExec => s.partitionFilters.collect {
        case d: DynamicPruningExpression => d.child
      }
    }.flatten
    val broadcastSubqueries = dpExprs.collect {
      case InSubqueryExec(_, b: SubqueryBroadcastExec, _, _, _, _) => b
    }
    assert(broadcastSubqueries.nonEmpty,
      s"expected a DPP filter reusing a broadcast exchange (aqe=$aqe):\n$plan")
    broadcastSubqueries.foreach { s =>
      val reused = s.child match {
        case _: ReusedExchangeExec => true
        case BroadcastQueryStageExec(_, _: ReusedExchangeExec, _) => true
        case b: BroadcastExchangeLike =>
          plan.exists {
            case ReusedExchangeExec(_, e) => e eq b
            case _ => false
          }
        case a: AdaptiveSparkPlanExec =>
          collectFirst(a) { case bqs: BroadcastQueryStageExec => bqs }.exists { bqs =>
            find(plan) {
              case ReusedExchangeExec(_, e) => e eq bqs.broadcast
              case b: BroadcastExchangeLike => b eq bqs.broadcast
              case _ => false
            }.isDefined
          }
        case _ => false
      }
      assert(reused,
        s"expected the DPP filter's broadcast exchange to be reused (aqe=$aqe):\n$s\nin\n$plan")
    }
  }

  test("Dynamic partition pruning's broadcast reuse survives end-to-end, under AQE on and off") {
    withTable("dpp_fact", "dpp_dim", "dpp_r", "dpp_q") {
      // `dpp_fact` (500 rows, 10 partitions on `store_id`) joins `dpp_dim`, which duplicates each
      // `store_id` 15x (150 rows total; 30 rows after filtering to `region = 'r0'` across 2 of 10
      // partitions). CBO estimates `500 * 30 / 10 = 1500 > max(500, 30) * 2 = 1000`, so the
      // broadcast join expands past 2x and passes `isShuffleOrExpandingJoin`. Asserting
      // `joinNode.left` IS pushed proves the rule fired on this join, while `!joinNode.right` +
      // `SubqueryBroadcast` proves DPP protection kept the broadcast build side unwrapped and
      // reusable end-to-end.
      val pad = "x" * 200
      val dimPad = "y" * 500
      val factRows = (0 until 10).flatMap(s =>
        (0 until 50).map(i => (s * 50 + i, s, (i + 1).toLong, s"$pad$i")))
      factRows.toDF("id", "store_id", "v", "comment")
        .write.partitionBy("store_id").format("parquet").saveAsTable("dpp_fact")
      val dimRows = (0 until 10).flatMap(s => Seq.fill(15)((s, s"r${s / 2}", s / 2, dimPad)))
      dimRows.toDF("store_id", "region", "region_id", "dim_pad")
        .write.format("parquet").saveAsTable("dpp_dim")
      (0 until 40).map(i => (i % 5, (i % 3) - 1)).toDF("k", "v")
        .write.format("parquet").saveAsTable("dpp_r")
      (0 until 20).map(i => (i % 5)).toDF("k")
        .write.format("parquet").saveAsTable("dpp_q")
      Seq("dpp_fact", "dpp_dim", "dpp_r", "dpp_q").foreach { t =>
        sql(s"ANALYZE TABLE $t COMPUTE STATISTICS FOR ALL COLUMNS")
      }

      val query =
        """
          |SELECT dim.region, SUM(fact.v)
          |FROM dpp_fact fact JOIN dpp_dim dim ON fact.store_id = dim.store_id
          |WHERE dim.region = 'r0'
          |GROUP BY dim.region
        """.stripMargin
      val base = runBaseline(query)

      // Subquery inside a DPP-protected broadcast build side must not be rewritten.
      val subInBuildQ =
        """
          |SELECT fact.v
          |FROM dpp_fact fact JOIN dpp_dim dim ON fact.store_id = dim.store_id
          |WHERE dim.region_id = (
          |  SELECT MAX(r.v) FROM dpp_r r JOIN dpp_q q ON r.k = q.k
          |)
        """.stripMargin
      val subInBuildBase = runBaseline(subInBuildQ)

      // Unpushed DPP-protected build side under COUNT(non_nullable, nullable) where the
      // non-nullable column (`nn_id`) is referenced nowhere else must NOT be pruned by
      // post-rewrite cleanup, or DPP broadcast reuse would be dropped.
      val dppCountQ =
        """
          |SELECT d.region, SUM(fact.v), COUNT(d.nn_id, d.region_id)
          |FROM dpp_fact fact
          |JOIN (SELECT store_id, region, COALESCE(region_id, 0) AS nn_id, region_id
          |      FROM dpp_dim WHERE region = 'r0') d
          |  ON fact.store_id = d.store_id
          |GROUP BY d.region
        """.stripMargin
      val dppCountBase = runBaseline(dppCountQ)

      def withDppConf[T](
          aqe: Boolean,
          threshold: Long = 10L * 1024 * 1024,
          reuse: Boolean = true,
          reuseOnly: Boolean = false)(f: => T): T = {
        withPushConf(broadcastThreshold = threshold, extra = Seq(
          SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
          SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> s"$reuseOnly",
          SQLConf.EXCHANGE_REUSE_ENABLED.key -> s"$reuse",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> s"$aqe"))(f)
      }

      Seq(true, false).foreach { aqe =>
        withDppConf(aqe = aqe) {
          val df = sql(query)
          val joinNode = df.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
          assert(joinNode.left.isInstanceOf[PartialAggregate] &&
            !joinNode.right.isInstanceOf[PartialAggregate])
          assertReusedDppBroadcast(df, aqe)
          checkAnswer(df, base)

          val dfSubBuild = sql(subInBuildQ)
          assert(dfSubBuild.queryExecution.optimizedPlan.subqueriesAll
            .forall(p => countPartialAggregates(p) === 0))
          assertReusedDppBroadcast(dfSubBuild, aqe)
          checkAnswer(dfSubBuild, subInBuildBase)

          val dfDppCount = sql(dppCountQ)
          val countJoin =
            dfDppCount.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
          assert(countJoin.left.isInstanceOf[PartialAggregate] &&
            !countJoin.right.isInstanceOf[PartialAggregate])
          assertReusedDppBroadcast(dfDppCount, aqe)
          checkAnswer(dfDppCount, dppCountBase)
        }
      }

      // Positive control for `subInBuildQ`: with exchange reuse disabled, subquery pushes.
      withDppConf(aqe = true, reuse = false) {
        val dfSubControl = sql(subInBuildQ)
        assert(dfSubControl.queryExecution.optimizedPlan.subqueriesAll
          .exists(p => countPartialAggregates(p) > 0))
        checkAnswer(dfSubControl, subInBuildBase)
      }

      // Build-side flip protection: pushing COUNT(comment) narrows `dpp_fact` (~110 KB -> ~10 KB)
      // below filtered `dpp_dim` (~16 KB), which would flip BHJ build side and drop DPP.
      val wideFlipQ =
        """
          |SELECT dim.region, dim.dim_pad, COUNT(fact.comment)
          |FROM dpp_fact fact JOIN dpp_dim dim ON fact.store_id = dim.store_id
          |WHERE dim.region = 'r0'
          |GROUP BY dim.region, dim.dim_pad
        """.stripMargin
      val wideFlipBase = runBaseline(wideFlipQ)
      Seq(true, false).foreach { aqe =>
        withDppConf(aqe = aqe, threshold = 30L * 1024) {
          val dfFlip = sql(wideFlipQ)
          assert(countPartialAggregates(dfFlip.queryExecution.optimizedPlan) === 0)
          assertReusedDppBroadcast(dfFlip, aqe)
          checkAnswer(dfFlip, wideFlipBase)
        }
      }

      // AQE dynamic SMJ -> BHJ DPP broadcast reuse: `dim` is statically > 10 KB (SMJ) and drops
      // below 10 KB after Wave 1, converting the outer join to BHJ whose broadcast DPP reuses iff
      // `dim` stays protected. `d0` reuses `dim`'s sole Wave-1 shuffle stage (and joins `fact` on
      // non-partition column `id` so only `dim` produces a DPP filter), establishing a strict
      // causal barrier so `fact`'s stage cannot be scheduled before `dim` converts the outer join
      // from SMJ to BHJ.
      val dimSubquery =
        """SELECT /*+ MERGE(d1, d2) */ d1.store_id, d1.region AS region
          |FROM dpp_dim d1 JOIN dpp_dim d2
          |  ON d1.store_id = d2.store_id AND d1.region = d2.region
          |WHERE d1.region = 'r0' AND CAST(d1.store_id AS STRING) = '0'
          |  AND d2.region = 'r0' AND CAST(d2.store_id AS STRING) = '0'""".stripMargin
      val aqeSmjToBhjQ =
        s"""
          |SELECT /*+ BROADCAST(d0) */ dim.region, d0.region, SUM(fact.v)
          |FROM dpp_fact fact
          |JOIN ($dimSubquery LIMIT 1) d0 ON fact.id >= d0.store_id
          |JOIN ($dimSubquery) dim ON fact.store_id = dim.store_id
          |GROUP BY dim.region, d0.region
        """.stripMargin
      val aqeSmjToBhjBase = runBaseline(aqeSmjToBhjQ,
        extra = Seq(
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> s"${10L * 1024}",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
          SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
          SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "true"))
      withDppConf(aqe = true, threshold = 10L * 1024, reuse = true, reuseOnly = true) {
        val dfAqeDpp = sql(aqeSmjToBhjQ)
        val optPlan = dfAqeDpp.queryExecution.optimizedPlan
        val outerJoin = optPlan.collectFirst { case j: Join => j }.get
        assert(!outerJoin.right.exists(_.isInstanceOf[PartialAggregate]),
          s"AQE SMJ -> BHJ DPP build side must stay protected:\n$optPlan")
        val initialPlan =
          dfAqeDpp.queryExecution.executedPlan.asInstanceOf[AdaptiveSparkPlanExec].initialPlan
        assert(collect(initialPlan) { case b: BroadcastHashJoinExec => b }.isEmpty,
          s"expected outer join to start as SMJ before AQE re-optimization:\n$initialPlan")
        assertReusedDppBroadcast(dfAqeDpp, aqe = true)
        val finalPlan = dfAqeDpp.queryExecution.executedPlan
        assert(collect(finalPlan) { case b: BroadcastHashJoinExec => b }.nonEmpty,
          s"expected AQE to convert outer SMJ to BHJ:\n$finalPlan")
        val leafStages = collect(finalPlan) {
          case q: QueryStageExec
              if !q.plan.isInstanceOf[ReusedExchangeExec] &&
                !q.plan.exists(_.isInstanceOf[QueryStageExec]) => q
        }
        assert(leafStages.size === 1,
          s"expected a single shared Wave-1 stage for deterministic scheduling:\n$finalPlan")
        checkAnswer(dfAqeDpp, aqeSmjToBhjBase)
      }
      // Positive control: with exchange reuse off (no DPP protection), `dim` does push.
      withDppConf(aqe = true, threshold = 10L * 1024, reuse = false, reuseOnly = true) {
        val dfControl = sql(aqeSmjToBhjQ)
        val optPlan = dfControl.queryExecution.optimizedPlan
        val outerJoin = optPlan.collectFirst { case j: Join => j }.get
        assert(outerJoin.right.exists(_.isInstanceOf[PartialAggregate]),
          s"expected right side to push when DPP protection is off:\n$optPlan")
        checkAnswer(dfControl, aqeSmjToBhjBase)
      }
    }
  }

  test("Nested CTE pushdown and all-DISTINCT deduplication") {
    withTable("ex_f", "ex_d", "ex_e") {
      saveAnalyzedTable(spark.range(0, 200, 1, 4)
        .selectExpr("coalesce(cast(id % 10 as int), 0) as k", "cast(id % 5 as int) as g",
          "coalesce(cast(id % 4 as int), 0) as h", "cast(id as bigint) as v"), "ex_f")
      saveAnalyzedTable(spark.range(0, 40, 1, 2)
        .selectExpr("coalesce(cast(id % 10 as int), 0) as k", "cast(id % 5 as int) as g"), "ex_d")
      saveAnalyzedTable(spark.range(0, 20, 1, 2)
        .selectExpr("coalesce(cast(id % 4 as int), 0) as h", "cast(id % 2 as int) as x"), "ex_e")

      // 1. Nested repeated CTE with HAVING under SUM vs MAX in UNION ALL: the identical inner CTE
      //    join pushes identically in both branches (preserving ReusedExchangeExec inside the CTE)
      //    while both outer joins push independently.
      val nestedCteQ =
        """
          |WITH c AS (
          |  SELECT f.g, f.h, SUM(f.v) AS s
          |  FROM ex_f f JOIN ex_d d ON f.k = d.k
          |  GROUP BY f.g, f.h HAVING SUM(f.v) > 0
          |)
          |SELECT e.x, SUM(c.s) FROM c JOIN ex_e e ON c.h = e.h GROUP BY e.x
          |UNION ALL
          |SELECT e.x, MAX(c.s) FROM c JOIN ex_e e ON c.h = e.h GROUP BY e.x
        """.stripMargin
      val nestedBase = runBaseline(nestedCteQ,
        extra = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"))
      withPushConf(extra = Seq(
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")) {
        val df = sql(nestedCteQ)
        assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 8)
        // Both copies of the inner CTE join push identically, so the entire pushed CTE body
        // (its SortMergeJoin over both pre-join PartialAggregates + partial merge) is reused via
        // a single ReusedExchangeExec across the two UNION ALL branches.
        val reusedCteJoinExchanges = collect(df.queryExecution.executedPlan) {
          case ReusedExchangeExec(_, ex)
              if ex.exists(_.isInstanceOf[BaseJoinExec]) &&
                ex.exists {
                  case h: HashAggregateExec => h.requiredChildDistributionExpressions.isEmpty
                  case _ => false
                } => ex
        }
        assert(reusedCteJoinExchanges.size === 1,
          s"expected the pushed inner CTE join exchange to be reused once:\n" +
            s"${df.queryExecution.executedPlan}")
        checkAnswer(df, nestedBase)
      }

      // 2. All-DISTINCT COUNT(DISTINCT) deduplicates eligible join children physically via
      //    InsertPartialDeduplication and matches baseline.
      val distinctQ =
        "SELECT d.g, COUNT(DISTINCT f.h) FROM ex_f f JOIN ex_d d ON f.k = d.k GROUP BY d.g"
      val distinctBase = runBaseline(distinctQ)
      withPushConf() {
        val dfDist = sql(distinctQ)
        checkAnswer(dfDist, distinctBase)
        assert(countPreShuffleDedupAggs(dfDist.queryExecution.executedPlan) === 2)
      }
    }
  }

  test("CHAR padding CBO penetration, narrow numerics, and EXPLAIN output") {
    withTable("num_f", "num_d") {
      sql("CREATE TABLE num_f(id INT, ck CHAR(4), b TINYINT, s SMALLINT, " +
        "fl FLOAT, d DOUBLE) USING parquet")
      sql("CREATE TABLE num_d(ck CHAR(4), g INT) USING parquet")
      sql(
        """
          |INSERT INTO num_f VALUES
          |  (1, 'a', -5Y, -300S, 1.5F, 2.5D), (2, 'a', 3Y, 100S, -0.5F, NULL),
          |  (3, 'a', 2Y, 50S, 0.5F, 1.0D), (4, 'a', 1Y, 25S, NULL, NULL),
          |  (5, 'b', -1Y, -1S, NULL, NULL), (6, 'b', 4Y, 10S, 2.0F, 3.5D),
          |  (7, 'b', 0Y, 0S, 0.0F, 0.0D), (8, 'b', NULL, NULL, NULL, NULL)
        """.stripMargin)
      sql(
        """
          |INSERT INTO num_d VALUES
          |  ('a', 1), ('a', 1), ('a', 1), ('a', 1),
          |  ('b', 2), ('b', 2), ('b', 2), ('b', 2)
        """.stripMargin)
      sql("ANALYZE TABLE num_f COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE num_d COMPUTE STATISTICS FOR ALL COLUMNS")

      // Real CHAR(4) `ReadSidePadding` CBO stat penetration at ratio = 0.5 (not 1.0):
      // num_f (NDV(ck)=2 / 8 = 0.25 <= 0.5) and num_d (2*sqrt(2) / 8 = 0.35 <= 0.5) both push.
      val numQ =
        """
          |SELECT d.g, f.ck, SUM(f.b), AVG(f.b), SUM(f.s), AVG(f.s),
          |       SUM(f.fl), AVG(f.fl), SUM(f.d), AVG(f.d)
          |FROM num_f f JOIN num_d d ON f.ck = d.ck
          |GROUP BY d.g, f.ck
        """.stripMargin
      Seq(true, false).foreach { ansi =>
        val numBase = runBaseline(numQ, ansi = ansi)
        withPushConf(ratio = 0.5, ansi = ansi) {
          val dfNum = sql(numQ)
          assert(countPartialAggregates(dfNum.queryExecution.optimizedPlan) === 2)
          checkAnswer(dfNum, numBase)
        }
      }

      // EXPLAIN observability: integral TRY_SUM preserves "try_sum" alias in PartialAggregate,
      // DeferredIntegralSum uses 2 buffer slots `(sumLo, sumHi)` with no `isEmpty`, and
      // MergeBuffer renders clean `merge_try_sum(..., mult=[...])` without leaking internal
      // scaling expressions (`scale128HighExact`) or synthetic `_merged_buf` projections.
      withPushConf(ratio = 1.0, ansi = true) {
        val tryDf = sql(
          """
            |SELECT d.g, TRY_SUM(f.b)
            |FROM num_f f JOIN num_d d ON f.ck = d.ck
            |GROUP BY d.g
          """.stripMargin)
        val explained = tryDf.queryExecution.explainString(FormattedMode)
        assert(explained.contains("HashAggregate"), explained)
        assert(explained.contains("partial_try_sum"), explained)
        assert(explained.contains("merge_try_sum(") && explained.contains("mult=["), explained)
        assert(!explained.contains("scale128HighExact") && !explained.contains("_merged_buf") &&
          !explained.contains("isEmpty"), explained)
      }
    }
  }

  test("Distinct-only pushdown across outer/cross joins and -0.0/0.0 string preservation") {
    withTable("flt_l", "flt_r") {
      saveAnalyzedTable(Seq(
        (Some(1), 10, -0.0D), (Some(1), 10, 0.0D), (Some(1), 10, -0.0D),
        (Some(2), 20, 1.0D), (Some(2), 20, 1.0D), (None: Option[Int], 30, 2.0D)
      ).toDF("k", "a", "d").repartition(2), "flt_l")
      saveAnalyzedTable(Seq(
        (Some(1), 100, -0.0D), (Some(1), 100, 0.0D), (Some(1), 100, 0.0D),
        (Some(3), 300, 3.0D), (Some(3), 300, 3.0D), (None: Option[Int], 400, 4.0D)
      ).toDF("k", "b", "d").repartition(2), "flt_r")

      Seq(
        (2, "SELECT DISTINCT l.a, r.b FROM flt_l l FULL OUTER JOIN flt_r r ON l.k = r.k"),
        (0, "SELECT DISTINCT l.a, r.b FROM flt_l l CROSS JOIN flt_r r")
      ).foreach { case (expectedDedups, q) =>
        val base = runBaseline(q)
        withPushConf(ratio = 1.0) {
          val df = sql(q)
          checkAnswer(df, base)
          assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 0)
          assert(countPreShuffleDedupAggs(df.queryExecution.executedPlan) === expectedDedups)
        }
      }

      // CAST(Double AS STRING) distinguishes -0.0 from 0.0, so left side must not collapse them.
      val castFltQ =
        "SELECT DISTINCT CAST(l.d AS STRING), r.d FROM flt_l l JOIN flt_r r ON l.k = r.k"
      withPushConf(ratio = 1.0) {
        val df = sql(castFltQ)
        assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 1)
        checkAnswer(df, Row("-0.0", 0.0D) :: Row("0.0", 0.0D) :: Nil)
      }
    }
  }

  test("Complex equi-join keys avoid extra shuffles and preserve non-binary collation semantics") {
    withTable("pk_f", "pk_d", "pk_t3", "pk_col_f", "pk_col_d") {
      saveAnalyzedTable(Seq(
        ("a", 1, 10L), ("A", 1, 20L), ("a", 1, 5L), ("b", 2, 30L), ("B", 2, 40L), ("b", 2, 5L)
      ).toDF("s", "k", "v").repartition(2), "pk_f")
      saveAnalyzedTable(Seq(
        ("A", 1L, 100), ("A", 1L, 200), ("B", 2L, 300), ("B", 2L, 400)
      ).toDF("s", "k", "w").repartition(2), "pk_d")
      saveAnalyzedTable(Seq((1L, 7), (1L, 7), (2L, 8), (2L, 8))
        .toDF("k", "w").repartition(2), "pk_t3")

      def countEnsureReqShuffles(df: DataFrame): Int =
        collect(df.queryExecution.executedPlan) {
          case s: ShuffleExchangeLike if s.shuffleOrigin == ENSURE_REQUIREMENTS => s
        }.size

      // Tier 1: GROUP BY UPPER(f.s) over ON UPPER(f.s) = d.s -- 0 shuffle after the SMJ.
      val tier1Q =
        """
          |SELECT UPPER(f.s), SUM(f.v)
          |FROM pk_f f JOIN pk_d d ON UPPER(f.s) = d.s
          |GROUP BY UPPER(f.s)
        """.stripMargin
      val (tier1BaseAns, tier1BaseShuffles) = withPushConf(ratio = -1.0) {
        val baseDf = sql(tier1Q)
        (baseDf.collect(), countEnsureReqShuffles(baseDf))
      }
      assert(tier1BaseShuffles === 2)
      withPushConf(ratio = 1.0) {
        val df1 = sql(tier1Q)
        assert(countPartialAggregates(df1.queryExecution.optimizedPlan) === 2)
        checkAnswer(df1, tier1BaseAns)
        assert(countEnsureReqShuffles(df1) === tier1BaseShuffles,
          s"pullOutJoinKeys must not add an extra ShuffleExchange:\n" +
            s"${df1.queryExecution.executedPlan}")
      }

      // Tier 2: CAST(f.k AS BIGINT) = d.k with GROUP BY f.k, d.k followed by a second join on
      // CAST(q.k AS BIGINT) = t3.k -- keeping CAST(f.k AS BIGINT) on the first SMJ preserves
      // HashPartitioning(CAST(k AS BIGINT)) through Aggregate, avoiding an extra shuffle on q.
      val tier2Q =
        """
          |WITH q AS (
          |  SELECT f.k, d.k AS dk, SUM(f.v) AS sv
          |  FROM pk_f f JOIN pk_d d ON CAST(f.k AS BIGINT) = d.k
          |  GROUP BY f.k, d.k
          |)
          |SELECT q.k, q.sv, t3.w
          |FROM q JOIN pk_t3 t3 ON CAST(q.k AS BIGINT) = t3.k
        """.stripMargin
      val (tier2BaseAns, tier2BaseShuffles) = withPushConf(ratio = -1.0) {
        val baseDf = sql(tier2Q)
        (baseDf.collect(), countEnsureReqShuffles(baseDf))
      }
      assert(tier2BaseShuffles === 3)
      withPushConf(ratio = 1.0) {
        val df2 = sql(tier2Q)
        assert(countPartialAggregates(df2.queryExecution.optimizedPlan) === 2)
        checkAnswer(df2, tier2BaseAns)
        assert(countEnsureReqShuffles(df2) === tier2BaseShuffles,
          s"keeping exact-column join key must preserve downstream partitioning:\n" +
            s"${df2.queryExecution.executedPlan}")
      }

      // Non-binary collation safety: UTF8_LCASE equates U+212A (3 UTF-8 bytes) and 'k' (1 byte),
      // so OCTET_LENGTH(s) must still be pulled out and both join matches preserved.
      saveAnalyzedTable(sql(
        "SELECT CAST(X'E284AA' AS STRING) COLLATE UTF8_LCASE AS s, 10L AS v " +
        "UNION ALL SELECT 'k' COLLATE UTF8_LCASE, 20L " +
        "UNION ALL SELECT 'k' COLLATE UTF8_LCASE, 0L").repartition(2), "pk_col_f")
      saveAnalyzedTable(Seq(1, 1, 3, 3).toDF("len").repartition(2), "pk_col_d")
      val colLenQ =
        """
          |SELECT COUNT(*), SUM(f.v)
          |FROM pk_col_f f JOIN pk_col_d d ON OCTET_LENGTH(f.s) = d.len
          |GROUP BY f.s
        """.stripMargin
      val colLenBase = runBaseline(colLenQ)
      withPushConf(ratio = 1.0) {
        val dfColLen = sql(colLenQ)
        assert(countPartialAggregates(dfColLen.queryExecution.optimizedPlan) === 2)
        checkAnswer(dfColLen, colLenBase)
        checkAnswer(dfColLen, Row(6L, 60L) :: Nil)
      }
    }
  }

  test("ReplaceHashWithSortAgg replaces pushed PartialAggregate over pre-sorted input") {
    withTable("sort_a", "sort_b", "sort_c") {
      saveAnalyzedTable(Seq((1, 10L), (1, 20L), (2, 30L), (2, 40L), (3, 50L))
        .toDF("k", "v").repartition(2), "sort_a")
      saveAnalyzedTable(Seq((1, 1), (1, 2), (2, 1), (3, 1))
        .toDF("k", "x").repartition(2), "sort_b")
      saveAnalyzedTable(Seq((1, 100L), (1, 200L), (2, 300L), (3, 400L))
        .toDF("k", "w").repartition(2), "sort_c")

      val sortAggQ =
        """
          |SELECT ab.k, SUM(ab.v), COUNT(ab.v), AVG(ab.v), SUM(c.w)
          |FROM (SELECT /*+ MERGE(a, b) */ a.k, a.v
          |      FROM sort_a a LEFT OUTER JOIN sort_b b ON a.k = b.k AND a.v > b.x) ab
          |JOIN sort_c c ON ab.k = c.k
          |GROUP BY ab.k
        """.stripMargin
      val sortAggBase = runBaseline(sortAggQ)
      Seq(true, false).foreach { codegen =>
        withPushConf(ratio = 1.0, extra = Seq(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.REPLACE_HASH_WITH_SORT_AGG_ENABLED.key -> "true",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> s"$codegen")) {
          val df = sql(sortAggQ)
          assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2)
          val preJoinSortAggs = collect(df.queryExecution.executedPlan) {
            case j: BaseJoinExec => collect(j) { case s: SortAggregateExec => s }
          }.flatten
          assert(preJoinSortAggs.nonEmpty,
            s"expected ReplaceHashWithSortAgg to plan PartialAggregate as SortAggregateExec " +
              s"(codegen=$codegen):\n${df.queryExecution.executedPlan}")
          assert(preJoinSortAggs.forall(s =>
            s.nodeName == "SortAggregate" && s.requiredChildDistributionExpressions.isEmpty),
            s"expected pushed SortAggregateExec nodeName to be SortAggregate with no required " +
              s"distribution:\n${df.queryExecution.executedPlan}")
          checkAnswer(df, sortAggBase)
        }
      }
    }
  }

  test("AQEPropagateEmptyRelation folds pushed PartialAggregate and deduplicates identical aggs") {
    withTempView("aqe_empty_f", "aqe_empty_d") {
      spark.range(0, 50, 1, 2)
        .selectExpr("CAST(id % 5 AS INT) AS k", "CAST(id AS BIGINT) AS v")
        .createOrReplaceTempView("aqe_empty_f")
      Seq((0, 10), (0, 10), (1, 20), (1, 20))
        .toDF("k", "g").repartition(2).createOrReplaceTempView("aqe_empty_d")

      val groupedQ =
        """
          |SELECT d.g, SUM(f.v), COUNT(*)
          |FROM (SELECT /*+ REPARTITION(2, k) */ k, v FROM aqe_empty_f WHERE v % 100 = 99) f
          |JOIN aqe_empty_d d ON f.k = d.k
          |GROUP BY d.g
        """.stripMargin
      val globalQ =
        """
          |SELECT SUM(f.v), COUNT(*)
          |FROM (SELECT /*+ REPARTITION(2, k) */ k, v FROM aqe_empty_f WHERE v % 100 = 99) f
          |JOIN aqe_empty_d d ON f.k = d.k
        """.stripMargin
      withPushConf(ratio = 1.0, extra = Seq(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2")) {
        val dfGrouped = sql(groupedQ)
        assert(countPartialAggregates(dfGrouped.queryExecution.optimizedPlan) === 2)
        checkAnswer(dfGrouped, Nil)
        assert(collect(dfGrouped.queryExecution.executedPlan) {
          case j: BaseJoinExec => j
        }.isEmpty,
          s"expected AQEPropagateEmptyRelation to eliminate join:\n" +
            s"${dfGrouped.queryExecution.executedPlan}")

        val dfGlobal = sql(globalQ)
        assert(countPartialAggregates(dfGlobal.queryExecution.optimizedPlan) === 2)
        checkAnswer(dfGlobal, Row(null, 0L) :: Nil)
        assert(collect(dfGlobal.queryExecution.executedPlan) {
          case j: BaseJoinExec => j
        }.isEmpty,
          s"expected AQEPropagateEmptyRelation to eliminate join:\n" +
            s"${dfGlobal.queryExecution.executedPlan}")
      }

      // Duplicate identical AggregateExpressions (`SUM(v)` + `SUM(v) + 1`) share one partial buffer
      // via `entryByKey`, while ANSI `SUM`/`AVG` and `TRY_SUM`/`TRY_AVG` stay distinct.
      val dupAndTryQ =
        """
          |SELECT d.g, SUM(f.v) AS s1, SUM(f.v) + 1 AS s2,
          |       TRY_SUM(f.v) AS ts, AVG(f.v) AS a, TRY_AVG(f.v) AS ta
          |FROM aqe_empty_f f JOIN aqe_empty_d d ON f.k = d.k
          |GROUP BY d.g
        """.stripMargin
      val dupAndTryBase = runBaseline(dupAndTryQ)
      withPushConf(ratio = 1.0, ansi = true) {
        val dfDup = sql(dupAndTryQ)
        val leftPa = dfDup.queryExecution.optimizedPlan
          .collectFirst { case j: Join => j.left.asInstanceOf[PartialAggregate] }.get
        // 4 distinct aggregate buffers on `f` (`SUM`, `TRY_SUM`, `AVG`, `TRY_AVG`), not 5 (shared
        // `SUM`) and not 2 (ANSI vs TRY kept separate).
        assert(leftPa.aggregateExpressions.size === 4,
          s"expected 4 distinct partial aggregates on left side: ${leftPa.aggregateExpressions}")
        checkAnswer(dfDup, dupAndTryBase)
      }
    }
  }

  test("N-way join tree end-to-end: 4-way star, buried M:N dim, 3-way chained mults, BIT_AND/OR") {
    withTable("nw_fact", "nw_d1", "nw_d2", "nw_d3", "nw_big") {
      saveAnalyzedTable(spark.range(0, 400, 1, 4)
        .selectExpr(
          "CAST(id % 5 AS INT) AS k1",
          "CAST(id % 4 AS INT) AS k2",
          "CAST(id % 3 AS INT) AS k3",
          "CAST(id % 16 AS INT) AS bits",
          "CAST((id % 50) * 1.25 AS DECIMAL(7, 2)) AS dec_v",
          "CAST(id - 200 AS BIGINT) AS v"), "nw_fact")
      val d1Base = Seq(
        (0, "a"), (0, "a"), (1, "a"), (1, "b"), (2, "b"), (2, "b"), (3, "c"), (4, "c"),
        (3, "c"), (4, "c"))
      saveAnalyzedTable((d1Base ++ d1Base ++ d1Base).toDF("k1", "g1").repartition(2), "nw_d1")
      val d2Base = Seq(
        (0, "x"), (0, "x"), (1, "x"), (1, "y"), (2, "y"), (3, "z"), (3, "z"), (2, "y"))
      saveAnalyzedTable((d2Base ++ d2Base ++ d2Base).toDF("k2", "g2").repartition(2), "nw_d2")
      saveAnalyzedTable(Seq((0, 10), (0, 10), (0, 10), (1, 20), (1, 20), (2, 30), (2, 30))
        .toDF("k3", "g3").repartition(2), "nw_d3")

      // 1. 4-way join where all 4 leaves push with chained multiplicities across SUM(BIGINT),
      //    SUM(DECIMAL), AVG(DECIMAL), COUNT(*), BIT_AND, BIT_OR under ANSI/non-ANSI & WSCG/off.
      val fourWayQ =
        """
          |SELECT d1.g1, d2.g2, d3.g3,
          |       SUM(f.v), SUM(f.dec_v), AVG(f.dec_v), COUNT(*),
          |       BIT_AND(f.bits), BIT_OR(f.bits)
          |FROM nw_fact f
          |JOIN nw_d1 d1 ON f.k1 = d1.k1
          |JOIN nw_d2 d2 ON f.k2 = d2.k2
          |JOIN nw_d3 d3 ON f.k3 = d3.k3
          |GROUP BY d1.g1, d2.g2, d3.g3
        """.stripMargin
      Seq(true, false).foreach { ansi =>
        val base = runBaseline(fourWayQ, ansi = ansi)
        Seq(true, false).foreach { wholeStage =>
          withPushConf(ratio = 1.0, ansi = ansi,
              extra = Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> s"$wholeStage")) {
            val df = sql(fourWayQ)
            assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 4)
            checkAnswer(df, base)
          }
        }
      }

      // 2. 3-way chained 128-bit cancellation across distinct join keys:
      //    k1=0 has 2 rows in nw_d1, k1=2 has 2 rows in nw_d1, k2=0 has 2 rows in nw_d2.
      //    PartialAggregate keeps (+2*Max) and (-2*Max) separate, so post-join MergeBuffer scales
      //    each by chained m1=2, m2=2 (+8*Max + -8*Max == 0) without false 64-bit overflow!
      saveAnalyzedTable(Seq(
        (0, 0, Long.MaxValue), (0, 0, Long.MaxValue),
        (2, 0, -Long.MaxValue), (2, 0, -Long.MaxValue)
      ).toDF("k1", "k2", "v").repartition(2), "nw_big")
      val cancel3Q =
        """
          |SELECT d2.g2, SUM(b.v), TRY_SUM(b.v)
          |FROM nw_big b
          |JOIN nw_d1 d1 ON b.k1 = d1.k1
          |JOIN nw_d2 d2 ON b.k2 = d2.k2
          |GROUP BY d2.g2
        """.stripMargin
      withPushConf(ratio = 1.0, ansi = true) {
        val dfCancel = sql(cancel3Q)
        assert(countPartialAggregates(dfCancel.queryExecution.optimizedPlan) === 3)
        checkAnswer(dfCancel, Row("x", 0L, 0L) :: Nil)
      }

      // 3. Unpushed fact with 2 buried pushed M:N dims (`scaleSingleRow` with chained `Seq(m1, m2)`
      //    on SUM(BIGINT), SUM(DECIMAL), AVG(DECIMAL), COUNT(*), SUM(DOUBLE)).
      withTable("nw_uf") {
        saveAnalyzedTable(spark.range(0, 10, 1, 2)
          .selectExpr(
            "CAST(id AS INT) AS id",
            "CAST(id % 5 AS INT) AS k1",
            "CAST(id % 4 AS INT) AS k2",
            "CAST(id * 10000000000000000L AS BIGINT) AS bv",
            "CAST(id * 1.5 AS DECIMAL(7, 2)) AS dv",
            "CAST(id * 0.5 AS DOUBLE) AS flt"), "nw_uf")
        val chainedSingleRowQ =
          """
            |SELECT f.id, SUM(f.bv), SUM(f.dv), AVG(f.dv), SUM(f.flt), COUNT(*)
            |FROM (SELECT id, k1, k2, bv, dv, flt FROM nw_uf GROUP BY id, k1, k2, bv, dv, flt) f
            |JOIN nw_d1 d1 ON f.k1 = d1.k1
            |JOIN nw_d2 d2 ON f.k2 = d2.k2
            |GROUP BY f.id
          """.stripMargin
        Seq(true, false).foreach { ansi =>
          val base = runBaseline(chainedSingleRowQ, ansi = ansi)
          withPushConf(ratio = 1.0, ansi = ansi) {
            val df = sql(chainedSingleRowQ)
            // `f` is already an Aggregate (skipped by isAlreadyReduced); d1 and d2 both push!
            assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2)
            checkAnswer(df, base)
          }
        }
      }
    }
  }

  test("Preserved-side pushdown end-to-end: LeftOuter, RightOuter, LeftSemi, LeftAnti & Q95") {
    // Use Parquet tables rather than `.repartition(2)` on LocalRelation so
    // `PushDownLeftSemiAntiJoin` does not push `LeftSemi`/`LeftAnti` below `Repartition` and
    // separate it from `Aggregate`.
    withTable("po_l", "po_r", "po_r2") {
      saveAnalyzedTable(Seq(
        (Some(1), "g1", Some(10L)), (Some(1), "g1", Some(20L)), (Some(1), "g2", None),
        (Some(2), "g1", Some(30L)), (Some(2), "g1", Some(40L)), // unmatched in Right
        (None: Option[Int], "g3", Some(50L)), (None: Option[Int], "g3", Some(60L))
      ).toDF("k", "g", "v").repartition(2), "po_l")
      saveAnalyzedTable(Seq(
        (Some(1), "r1", Some(100L)), (Some(1), "r1", Some(200L)),
        (Some(3), "r2", Some(300L)), (Some(3), "r2", Some(400L)), // unmatched in Left
        (Some(3), "r2", Some(300L)), (None: Option[Int], "r3", Some(500L))
      ).toDF("k", "rg", "w").repartition(2), "po_r")
      saveAnalyzedTable(Seq((1, 1), (1, 2), (3, 1), (3, 2))
        .toDF("k", "wh").repartition(2), "po_r2")

      val queries = Seq(
        // LeftOuter: matched, unmatched NULL-padded, NULL join keys, COALESCE on null-supplied side
        (1, 0,
          """
            |SELECT r.rg, SUM(l.v), SUM(r.w), SUM(COALESCE(r.w, 10L)), COUNT(*), COUNT(r.w)
            |FROM po_l l LEFT OUTER JOIN po_r r ON l.k = r.k
            |GROUP BY r.rg
          """.stripMargin),
        // RightOuter: symmetric preserved right side pushdown
        (1, 0,
          """
            |SELECT l.g, SUM(r.w), SUM(l.v), SUM(COALESCE(l.v, 5L)), COUNT(*), COUNT(l.v)
            |FROM po_l l RIGHT OUTER JOIN po_r r ON l.k = r.k
            |GROUP BY l.g
          """.stripMargin),
        // LeftSemi: left pushed logically with SUM/COUNT + right deduplicated physically
        (1, 1,
          """
            |SELECT l.g, SUM(l.v), COUNT(*)
            |FROM po_l l LEFT SEMI JOIN po_r r ON l.k = r.k
            |GROUP BY l.g
          """.stripMargin),
        // LeftAnti: left pushed logically with SUM/COUNT (including NULL keys) + right deduped
        (1, 1,
          """
            |SELECT l.g, SUM(l.v), COUNT(*)
            |FROM po_l l LEFT ANTI JOIN po_r r ON l.k = r.k
            |GROUP BY l.g
          """.stripMargin),
        // Q95-style LeftSemi whose right subtree is an inner join: left pushed with SUM + inner
        // right-side join shuffles (2 leaf exchanges) deduplicated physically
        (1, 2,
          """
            |SELECT l.g, SUM(l.v), COUNT(*)
            |FROM po_l l LEFT SEMI JOIN (
            |  SELECT r1.k FROM po_r r1 JOIN po_r2 r2 ON r1.k = r2.k
            |) sub ON l.k = sub.k
            |GROUP BY l.g
          """.stripMargin)
      )

      Seq(true, false).foreach { ansi =>
        queries.foreach { case (expectedPas, expectedDedups, q) =>
          val base = runBaseline(q, ansi = ansi)
          withPushConf(ratio = 1.0, ansi = ansi) {
            val df = sql(q)
            assert(countPartialAggregates(df.queryExecution.optimizedPlan) === expectedPas,
              s"expected $expectedPas PartialAggregates (ansi=$ansi) for:\n$q\n" +
                s"plan:\n${df.queryExecution.optimizedPlan}")
            checkAnswer(df, base)
            assert(countPreShuffleDedupAggs(df.queryExecution.executedPlan) === expectedDedups,
              s"expected $expectedDedups physical dedup aggs (ansi=$ansi) for:\n$q\n" +
                s"plan:\n${df.queryExecution.executedPlan}")
          }
        }
      }
    }
  }

  test("Missing stats end-to-end: 1-level push below top shuffle join for ratio < 1.0 and 1.0") {
    withTempView("ns_a", "ns_b", "ns_c") {
      Seq((1, 10, 100L), (1, 10, 200L), (2, 20, 300L), (3, 30, 400L))
        .toDF("k", "g", "v").repartition(2).createOrReplaceTempView("ns_a")
      Seq((1, 100), (1, 100), (2, 200))
        .toDF("k", "d").repartition(2).createOrReplaceTempView("ns_b")
      Seq((10, 1000), (10, 1000), (20, 2000))
        .toDF("g", "w").repartition(2).createOrReplaceTempView("ns_c")

      val factAggQueries = Seq(
        "SELECT a.g, SUM(a.v) FROM ns_a a JOIN ns_b b ON a.k = b.k GROUP BY a.g",
        "SELECT SUM(a.v) FROM ns_a a JOIN ns_b b ON a.k = b.k"
      )
      val countStarQ = "SELECT a.k, COUNT(*) FROM ns_a a JOIN ns_b b ON a.k = b.k GROUP BY a.k"
      val dualAggQ =
        "SELECT a.k, SUM(a.v), SUM(b.d) FROM ns_a a JOIN ns_b b ON a.k = b.k GROUP BY a.k"
      val distinctQ = "SELECT DISTINCT a.g, b.d FROM ns_a a LEFT OUTER JOIN ns_b b ON a.k = b.k"
      val nestedJoinQ =
        """
          |SELECT c.w, SUM(a.v)
          |FROM (ns_a a JOIN ns_b b ON a.k = b.k)
          |JOIN ns_c c ON a.g = c.g
          |GROUP BY c.w
        """.stripMargin
      val topBhjOverSmjQ =
        """
          |SELECT /*+ BROADCAST(c) */ c.w, SUM(a.v)
          |FROM (ns_a a JOIN ns_b b ON a.k = b.k)
          |JOIN ns_c c ON a.g = c.g
          |GROUP BY c.w
        """.stripMargin
      val topSmjOverBhjQ =
        """
          |SELECT /*+ BROADCAST(c) */ b.d, SUM(a.v)
          |FROM (ns_a a JOIN ns_c c ON a.g = c.g)
          |JOIN ns_b b ON a.k = b.k
          |GROUP BY b.d
        """.stripMargin
      val semiNestedQ =
        """
          |SELECT a.k, a.v
          |FROM ns_a a
          |LEFT SEMI JOIN (
          |  SELECT b.k FROM ns_b b JOIN ns_c c ON b.d = c.g * 10
          |) sub ON a.k = sub.k
        """.stripMargin
      val allQueries = factAggQueries ++ Seq(
        countStarQ, distinctQ, nestedJoinQ, topBhjOverSmjQ, topSmjOverBhjQ, semiNestedQ, dualAggQ)
      val baselines = allQueries.map(runBaseline(_))

      // 1. `ratio = 0.5` without stats: never blind-pushes equal-size tables (avoiding regressions
      //    when column stats are unavailable); physical dedup also respects the ratio gate.
      withPushConf(ratio = 0.5) {
        allQueries.zip(baselines).foreach { case (q, base) =>
          val df = sql(q)
          assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 0,
            s"expected no blind PartialAggregate without stats at ratio 0.5 for $q:\n" +
              df.queryExecution.optimizedPlan)
          checkAnswer(df, base)
          assert(countPreShuffleDedupAggs(df.queryExecution.executedPlan) === 0)
        }
      }

      // 2. `ratio = 1.0` without stats: pushes both sides at top shuffle level; in nested shuffle
      //    joins, same-side agg owner recurses while opposite-side PartialCount stops at depth 1;
      //    physical InsertPartialDeduplication handles LeftOuter DISTINCT and LeftSemi right sides.
      withPushConf(ratio = 1.0) {
        (factAggQueries :+ countStarQ).zip(baselines).foreach { case (q, base) =>
          val df = sql(q)
          val j = df.queryExecution.optimizedPlan.collectFirst { case join: Join => join }.get
          assert(j.left.isInstanceOf[PartialAggregate] && j.right.isInstanceOf[PartialAggregate],
            s"expected both sides pushed at ratio 1.0 for $q:\n" +
              df.queryExecution.optimizedPlan)
          checkAnswer(df, base)
        }
        val dfDual10 = sql(dualAggQ)
        val jDual10 = dfDual10.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
        assert(jDual10.left.isInstanceOf[PartialAggregate] &&
          jDual10.right.isInstanceOf[PartialAggregate])
        checkAnswer(dfDual10, baselines(8))

        val dfDist10 = sql(distinctQ)
        checkAnswer(dfDist10, baselines(3))
        assert(countPreShuffleDedupAggs(dfDist10.queryExecution.executedPlan) === 2)

        val dfNested10 = sql(nestedJoinQ)
        val top10 = dfNested10.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
        val inner10 = top10.left.collectFirst { case j: Join => j }.get
        assert(top10.right.isInstanceOf[PartialAggregate] &&
          inner10.left.isInstanceOf[PartialAggregate] &&
          !inner10.right.isInstanceOf[PartialAggregate],
          s"expected depth-2 same-side & depth-1 opposite-side mult only:\n" +
            dfNested10.queryExecution.optimizedPlan)
        checkAnswer(dfNested10, baselines(4))

        // Top-level non-expanding BHJ over inner SMJ pushes BOTH SMJ children at ratio 1.0.
        val dfTopBhj10 = sql(topBhjOverSmjQ)
        val topBhj10 =
          dfTopBhj10.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
        val innerSmj10 = topBhj10.left.collectFirst { case j: Join => j }.get
        assert(!topBhj10.left.isInstanceOf[PartialAggregate] &&
          !topBhj10.right.isInstanceOf[PartialAggregate] &&
          innerSmj10.left.isInstanceOf[PartialAggregate] &&
          innerSmj10.right.isInstanceOf[PartialAggregate])
        checkAnswer(dfTopBhj10, baselines(5))

        val dfTopSmj10 = sql(topSmjOverBhjQ)
        val topSmj10 =
          dfTopSmj10.queryExecution.optimizedPlan.collectFirst { case j: Join => j }.get
        assert(topSmj10.left.isInstanceOf[PartialAggregate] &&
          topSmj10.right.isInstanceOf[PartialAggregate] &&
          countPartialAggregates(topSmj10.left.asInstanceOf[PartialAggregate].child) === 0)
        checkAnswer(dfTopSmj10, baselines(6))

        val dfSemi10 = sql(semiNestedQ)
        checkAnswer(dfSemi10, baselines(7))
        assert(countPreShuffleDedupAggs(dfSemi10.queryExecution.executedPlan) >= 1)
      }
    }
  }

  test("EqualNullSafe (<=>) preserves null-safe semantics for StructType, NullType, and exprs") {
    withTempView("eq_l", "eq_r") {
      sql(
        """
          |SELECT * FROM VALUES
          |  (1, named_struct('a', 1, 'b', CAST(NULL AS INT)), CAST(NULL AS VOID), 'ab', 10L),
          |  (1, named_struct('a', 1, 'b', CAST(NULL AS INT)), CAST(NULL AS VOID), 'AB', 20L),
          |  (2, CAST(NULL AS STRUCT<a: INT, b: INT>),
          |   CAST(NULL AS VOID), CAST(NULL AS STRING), 30L),
          |  (2, CAST(NULL AS STRUCT<a: INT, b: INT>),
          |   CAST(NULL AS VOID), CAST(NULL AS STRING), 40L),
          |  (3, named_struct('a', 1, 'b', 2), CAST(NULL AS VOID), 'cd', 50L)
          |AS t(g, s, n, txt, v)
        """.stripMargin).repartition(2).createOrReplaceTempView("eq_l")
      sql(
        """
          |SELECT * FROM VALUES
          |  (named_struct('a', 1, 'b', CAST(NULL AS INT)), CAST(NULL AS VOID), 'Ab'),
          |  (named_struct('a', 1, 'b', CAST(NULL AS INT)), CAST(NULL AS VOID), 'aB'),
          |  (CAST(NULL AS STRUCT<a: INT, b: INT>), CAST(NULL AS VOID), CAST(NULL AS STRING)),
          |  (named_struct('a', 1, 'b', 99), CAST(NULL AS VOID), 'CD')
          |AS t(s, n, txt)
        """.stripMargin).repartition(2).createOrReplaceTempView("eq_r")

      val queries = Seq(
        "SELECT l.g, SUM(l.v), COUNT(*) FROM eq_l l JOIN eq_r r ON l.s <=> r.s GROUP BY l.g",
        "SELECT l.g, SUM(l.v) FROM eq_l l JOIN eq_r r ON l.n <=> r.n GROUP BY l.g",
        "SELECT l.g, SUM(l.v) FROM eq_l l JOIN eq_r r ON UPPER(l.txt) <=> UPPER(r.txt) GROUP BY l.g"
      )
      val baselines = queries.map(runBaseline(_))
      withPushConf(ratio = 1.0) {
        queries.zip(baselines).foreach { case (q, base) =>
          val df = sql(q)
          val j = df.queryExecution.optimizedPlan.collectFirst { case join: Join => join }.get
          assert(j.condition.exists(_.isInstanceOf[EqualNullSafe]),
            s"EqualNullSafe must not be downgraded to EqualTo for $q:\n" +
              df.queryExecution.optimizedPlan)
          assert(j.left.isInstanceOf[PartialAggregate] && j.right.isInstanceOf[PartialAggregate])
          checkAnswer(df, base)
        }
      }
    }
  }

  test("SetDeduplication traverses top-level BHJ for COUNT(DISTINCT) and LeftOuter DISTINCT") {
    withTempView("sd_f1", "sd_f2", "sd_dim") {
      Seq((1, 10, 100), (1, 10, 100), (1, 10, 200), (2, 20, 300), (2, 20, 300), (3, 20, 400))
        .toDF("k", "dk", "v").repartition(2).createOrReplaceTempView("sd_f1")
      Seq((1, 1000), (1, 1000), (2, 2000))
        .toDF("k", "w").repartition(2).createOrReplaceTempView("sd_f2")
      Seq((10, "g1"), (20, "g2"))
        .toDF("dk", "g").createOrReplaceTempView("sd_dim")

      val qCountDistinct =
        """
          |SELECT /*+ BROADCAST(d) */ d.g, COUNT(DISTINCT f1.v)
          |FROM (sd_f1 f1 JOIN sd_f2 f2 ON f1.k = f2.k)
          |JOIN sd_dim d ON f1.dk = d.dk
          |GROUP BY d.g
        """.stripMargin
      val qLeftOuterDistinct =
        """
          |SELECT /*+ BROADCAST(d) */ DISTINCT d.g, f1.v, COALESCE(f2.w, -1)
          |FROM (sd_f1 f1 LEFT OUTER JOIN sd_f2 f2 ON f1.k = f2.k)
          |JOIN sd_dim d ON f1.dk = d.dk
        """.stripMargin
      val baseCD = runBaseline(qCountDistinct)
      val baseLO = runBaseline(qLeftOuterDistinct)

      withPushConf(ratio = 1.0) {
        Seq((qCountDistinct, baseCD), (qLeftOuterDistinct, baseLO)).foreach { case (q, base) =>
          val df = sql(q)
          checkAnswer(df, base)
          // Physical InsertPartialDeduplication traverses the top-level BHJ and inserts pre-shuffle
          // dedup HashAggregateExecs beneath the inner SMJ's ShuffleExchanges.
          assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 0)
          assert(countPreShuffleDedupAggs(df.queryExecution.executedPlan) === 2,
            s"expected 2 pre-shuffle dedup aggs under inner SMJ:\n" +
              s"${df.queryExecution.executedPlan}")
        }
      }
    }
  }

  test("ReuseExchange shares pre-shuffle Partial Hash/Sort/ObjectHashAggregateExec with pushed " +
      "PartialAggregate") {
    withTempView("reuse_f", "reuse_f2", "reuse_f_sorted", "reuse_d") {
      Seq((1, 10L), (1, 20L), (2, 30L), (2, 40L), (3, 50L))
        .toDF("k", "v").repartition(2).createOrReplaceTempView("reuse_f")
      Seq((1, 1, 10L), (1, 1, 20L), (1, 2, 15L), (2, 1, 30L), (3, 1, 50L))
        .toDF("k", "k2", "v").repartition(2).createOrReplaceTempView("reuse_f2")
      // SMJ on (k, k2) with a non-equi predicate outputs [k ASC, k2 ASC] ordering (enabling
      // `ReplaceHashWithSortAgg` for partial grouping on `k`) while HashPartitioning(k, k2) does
      // not satisfy ClusteredDistribution(k) (forcing a post-partial Exchange on `k` to reuse).
      sql(
        """
          |SELECT /*+ MERGE(x, y) */ x.k, x.v
          |FROM reuse_f2 x LEFT OUTER JOIN reuse_f2 y
          |  ON x.k = y.k AND x.k2 = y.k2 AND x.v > y.v
        """.stripMargin).createOrReplaceTempView("reuse_f_sorted")
      Seq((1, "g1"), (2, "g2"), (3, "g3"))
        .toDF("k", "g").repartition(2).createOrReplaceTempView("reuse_d")

      // Both branches scan the same input and run an identical pre-shuffle `Partial` aggregate on
      // `k` with `partial_count(1)` before shuffling on `k`: the left branch via standard
      // `GROUP BY k` and the right branch via pushed `PartialAggregate` under a shuffle join.
      def query(factView: String): String =
        s"""
           |SELECT k, cnt FROM (SELECT k, COUNT(1) AS cnt FROM $factView GROUP BY k) a
           |UNION ALL
           |SELECT d.k, COUNT(1) AS cnt
           |FROM $factView f JOIN reuse_d d ON f.k = d.k
           |GROUP BY d.k
         """.stripMargin

      val qHash = query("reuse_f")
      val qSort = query("reuse_f_sorted")
      val baseHash = runBaseline(qHash)
      val baseSort = runBaseline(qSort)

      val cases: Seq[(String, String, Array[Row], Seq[(String, String)], SparkPlan => Boolean)] =
        Seq(
          ("HashAggregateExec", qHash, baseHash, Nil, _.isInstanceOf[HashAggregateExec]),
          ("ObjectHashAggregateExec", qHash, baseHash,
            Seq("spark.sql.test.forceApplyObjectHashAggregate" -> "true"),
            _.isInstanceOf[ObjectHashAggregateExec]),
          ("SortAggregateExec", qSort, baseSort,
            Seq(SQLConf.REPLACE_HASH_WITH_SORT_AGG_ENABLED.key -> "true"),
            _.isInstanceOf[SortAggregateExec])
        )

      cases.foreach { case (label, q, base, extraConf, isExpectedAgg) =>
        withPushConf(ratio = 1.0, extra = Seq(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true") ++ extraConf) {
          val df = sql(q)
          assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2, label)
          val reusedExchanges = collect(df.queryExecution.executedPlan) {
            case r: ReusedExchangeExec => r
          }
          assert(reusedExchanges.exists(r => r.child.exists(isExpectedAgg)),
            s"expected ReuseExchange over $label between normal Partial agg and pushed " +
              s"PartialAggregate:\n${df.queryExecution.executedPlan}")
          checkAnswer(df, base)
        }
      }
    }
  }

  test("MERGE hint and UTF8_LCASE collated join push PartialAggregate below broadcast threshold") {
    withTempView("mh_a", "mh_b", "col_s1", "col_s2") {
      Seq((1, 10L), (1, 20L), (2, 30L), (2, 40L))
        .toDF("k", "v").repartition(2).createOrReplaceTempView("mh_a")
      Seq((1, "x"), (1, "y"), (2, "z"))
        .toDF("k", "g").repartition(2).createOrReplaceTempView("mh_b")
      Seq(("a", 10L), ("A", 20L), ("b", 30L), ("B", 40L))
        .toDF("k", "v").selectExpr("k COLLATE UTF8_LCASE AS k", "v")
        .repartition(2).createOrReplaceTempView("col_s1")
      Seq(("A", 1), ("a", 1), ("B", 2), ("b", 2))
        .toDF("k", "g").selectExpr("k COLLATE UTF8_LCASE AS k", "g")
        .repartition(2).createOrReplaceTempView("col_s2")

      val mergeQ =
        """
          |SELECT /*+ MERGE(a, b) */ b.g, SUM(a.v)
          |FROM mh_a a JOIN mh_b b ON a.k = b.k
          |GROUP BY b.g
        """.stripMargin
      // `RewriteCollationJoin` wraps bare `AttributeReference = AttributeReference` in
      // `CollationKey` (binary-stable), whereas expression keys such as `UPPER(a.k) = UPPER(b.k)`
      // remain non-binary `UTF8_LCASE` so `JoinSelection` cannot use BHJ and falls back to SMJ.
      val colQ =
        """
          |SELECT b.g, SUM(a.v)
          |FROM col_s1 a JOIN col_s2 b ON UPPER(a.k) = UPPER(b.k)
          |GROUP BY b.g
        """.stripMargin
      val baseMerge = runBaseline(mergeQ)
      val baseCol = runBaseline(colQ)

      withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024) {
        val dfMerge = sql(mergeQ)
        assert(countPartialAggregates(dfMerge.queryExecution.optimizedPlan) === 2)
        checkAnswer(dfMerge, baseMerge)

        val dfCol = sql(colQ)
        assert(countPartialAggregates(dfCol.queryExecution.optimizedPlan) === 2)
        assert(collect(dfCol.queryExecution.executedPlan) {
          case _: BroadcastHashJoinExec => true
        }.isEmpty)
        checkAnswer(dfCol, baseCol)
      }
    }
  }

  test("FILTER (WHERE ...) splitting end-to-end across inner, outer, and non-exact filter cols") {
    withTable("flt_agg_l", "flt_agg_r") {
      val leftRows = Seq(
        (Some(1), "g1", 10L, 1, -0.0D), (Some(1), "g1", 20L, 0, 0.0D),
        (Some(1), "g2", 30L, 1, -0.0D), (Some(2), "g1", 40L, 1, 1.0D),
        (Some(2), "g1", 50L, 0, 1.0D), (Some(3), "g3", 60L, 1, 2.0D),
        (None: Option[Int], "g4", 70L, 1, 3.0D))
      saveAnalyzedTable((leftRows ++ leftRows ++ leftRows).toDF("k", "g", "v", "flag", "d")
        .repartition(2), "flt_agg_l")
      val rightRows = Seq(
        (Some(1), "r1", 100L, 1, -0.0D), (Some(1), "r1", 200L, 0, 0.0D),
        (Some(1), "r2", 300L, 1, -0.0D), (Some(2), "r1", 400L, 1, 1.0D),
        (Some(4), "r3", 500L, 0, 2.0D), (None: Option[Int], "r4", 600L, 1, 3.0D))
      saveAnalyzedTable((rightRows ++ rightRows ++ rightRows).toDF("k", "rg", "w", "rflag", "rd")
        .repartition(2), "flt_agg_r")

      val queries = Seq(
        // Same-side FILTER + opposite-side FILTER + COUNT(*) FILTER (WHERE ...)
        (2,
          """
            |SELECT l.g,
            |       SUM(l.v) FILTER (WHERE l.flag = 1),
            |       AVG(l.v) FILTER (WHERE l.flag = 1),
            |       SUM(l.v) FILTER (WHERE r.rflag = 1),
            |       COUNT(*) FILTER (WHERE r.rflag = 1),
            |       COUNT(l.v) FILTER (WHERE r.rflag = 0)
            |FROM flt_agg_l l JOIN flt_agg_r r ON l.k = r.k
            |GROUP BY l.g
          """.stripMargin),
        // LeftOuter with FILTER on null-supplying right side (r.rg IS NULL matches unmatched rows)
        (1,
          """
            |SELECT l.g,
            |       SUM(l.v) FILTER (WHERE r.rg IS NULL),
            |       SUM(l.v) FILTER (WHERE l.flag = 1),
            |       COUNT(*) FILTER (WHERE r.rg IS NULL),
            |       COUNT(*) FILTER (WHERE r.rflag = 1)
            |FROM flt_agg_l l LEFT OUTER JOIN flt_agg_r r ON l.k = r.k
            |GROUP BY l.g
          """.stripMargin),
        // Opposite-side FILTER on Double `-0.0` vs `0.0`: left pushes, right stays ungrouped so
        // CAST(r.rd AS STRING) = '-0.0' sees exact -0.0/0.0 bits.
        (1,
          """
            |SELECT l.g, SUM(l.v) FILTER (WHERE CAST(r.rd AS STRING) = '-0.0')
            |FROM flt_agg_l l JOIN flt_agg_r r ON l.k = r.k
            |GROUP BY l.g
          """.stripMargin),
        // Cross-side FILTER cannot split across the join -> stays unpushed.
        (0,
          """
            |SELECT l.g, SUM(l.v) FILTER (WHERE l.flag = 1 AND r.rflag = 1)
            |FROM flt_agg_l l JOIN flt_agg_r r ON l.k = r.k
            |GROUP BY l.g
          """.stripMargin)
      )

      for (ansi <- Seq(true, false); wholeStage <- Seq(true, false)) {
        queries.foreach { case (expectedPas, q) =>
          val base = runBaseline(q, ansi = ansi)
          withPushConf(ratio = 1.0, ansi = ansi,
              extra = Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> s"$wholeStage")) {
            val df = sql(q)
            assert(countPartialAggregates(df.queryExecution.optimizedPlan) === expectedPas,
              s"expected $expectedPas PartialAggregates (ansi=$ansi, wscg=$wholeStage) for:\n$q\n" +
                s"plan:\n${df.queryExecution.optimizedPlan}")
            checkAnswer(df, base)
          }
        }
      }
    }
  }

  test("CBO_OFF ratio = 0.5 small asymmetric PartialCount pushes only when adaptive agg is on") {
    withTable("asym_big", "asym_small") {
      // Save Parquet tables WITHOUT `ANALYZE TABLE` (CBO disabled, sizeInBytes from file sizes):
      // `asym_big` is > 100x larger than `asym_small`, and `asym_small` <= 8 * broadcastThreshold.
      spark.range(0, 200000, 1, 4)
        .selectExpr("CAST(id % 100 AS INT) AS k", "CAST(id AS BIGINT) AS v",
          "REPEAT('x', 80) AS pad")
        .write.format("parquet").mode("overwrite").saveAsTable("asym_big")
      spark.range(0, 200, 1, 2)
        .selectExpr("CAST(id % 20 AS INT) AS k", "CAST(id % 5 AS INT) AS g")
        .write.format("parquet").mode("overwrite").saveAsTable("asym_small")

      val q =
        """
          |SELECT s.g, SUM(b.v)
          |FROM asym_big b JOIN asym_small s ON b.k = s.k
          |GROUP BY s.g
        """.stripMargin
      val base = runBaseline(q)

      val smallBytes = spark.table("asym_small").queryExecution.optimizedPlan.stats.sizeInBytes
      val bigBytes = spark.table("asym_big").queryExecution.optimizedPlan.stats.sizeInBytes
      assert(bigBytes >= smallBytes * 100,
        s"expected >=100x size asymmetry: big=$bigBytes, small=$smallBytes")
      // Set broadcastThreshold just below `smallBytes` so the join is an SMJ while
      // `smallBytes <= 8 * broadcastThreshold`.
      val threshold = (smallBytes.toLong / 2).max(1L)

      withPushConf(ratio = 0.5, broadcastThreshold = threshold, extra = Seq(
        SQLConf.CBO_ENABLED.key -> "false",
        SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key -> "true")) {
        val df = sql(q)
        val j = df.queryExecution.optimizedPlan.collectFirst { case join: Join => join }.get
        assert(!j.left.isInstanceOf[PartialAggregate] && j.right.isInstanceOf[PartialAggregate],
          s"expected small asymmetric PartialCount on right under CBO_OFF 0.5:\n" +
            df.queryExecution.optimizedPlan)
        checkAnswer(df, base)
      }

      // Turning off adaptivePartialAggregation disables no-stats speculative PartialCount.
      withPushConf(ratio = 0.5, broadcastThreshold = threshold, extra = Seq(
        SQLConf.CBO_ENABLED.key -> "false",
        SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key -> "false")) {
        val df = sql(q)
        assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 0)
        checkAnswer(df, base)
      }
    }
  }

  test("CoalesceBucketsInJoin looks through pushed PartialAggregate to avoid join shuffle") {
    withTable("cb_t4", "cb_t8") {
      spark.range(0, 200, 1, 4)
        .selectExpr("CAST(id % 10 AS INT) AS k", "CAST(id AS BIGINT) AS v")
        .write.format("parquet").bucketBy(4, "k").sortBy("k").mode("overwrite")
        .saveAsTable("cb_t4")
      spark.range(0, 200, 1, 4)
        .selectExpr("CAST(id % 10 AS INT) AS k", "CAST(id % 3 AS INT) AS g")
        .write.format("parquet").bucketBy(8, "k").sortBy("k").mode("overwrite")
        .saveAsTable("cb_t8")
      sql("ANALYZE TABLE cb_t4 COMPUTE STATISTICS FOR ALL COLUMNS")
      sql("ANALYZE TABLE cb_t8 COMPUTE STATISTICS FOR ALL COLUMNS")

      val q =
        """
          |SELECT b.g, SUM(a.v)
          |FROM cb_t4 a JOIN cb_t8 b ON a.k = b.k
          |GROUP BY b.g
        """.stripMargin
      val base = runBaseline(q)

      withPushConf(ratio = 0.5, extra = Seq(
        SQLConf.COALESCE_BUCKETS_IN_JOIN_ENABLED.key -> "true",
        SQLConf.COALESCE_BUCKETS_IN_JOIN_MAX_BUCKET_RATIO.key -> "4")) {
        val df = sql(q)
        assert(countPartialAggregates(df.queryExecution.optimizedPlan) === 2)
        checkAnswer(df, base)
        val coalescedScans = collect(df.queryExecution.executedPlan) {
          case s: FileSourceScanExec if s.optionalNumCoalescedBuckets.contains(4) => s
        }
        assert(coalescedScans.size === 1,
          s"expected CoalesceBucketsInJoin to coalesce 8-bucket scan to 4 through " +
            s"PartialAggregate:\n${df.queryExecution.executedPlan}")
      }
    }
  }

  test("TPC-DS SF100 CBO and CBO_OFF plans push partial aggregation and physical dedup") {
    val dbName = "tpcds_sf100_push_agg_db"
    val tableNames = Seq(
      "store_sales", "catalog_sales", "web_sales", "store_returns",
      "customer", "customer_address", "customer_demographics", "date_dim", "item", "store")
    val ratioKey = SQLConf.PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN_MAX_REDUCTION_RATIO.key

    def isPureCountOne(pa: PartialAggregate): Boolean =
      pa.aggregateExpressions.size == 1 && (pa.aggregateExpressions.head.aggregateFunction match {
        case Count(Seq(Literal(1, _))) => true
        case _ => false
      })

    def collectPartialAggs(df: DataFrame): Seq[PartialAggregate] =
      df.queryExecution.optimizedPlan.collectWithSubqueries { case p: PartialAggregate => p }

    def readTpcds(dir: String, q: String): String =
      resourceToString(s"$dir/$q.sql", classLoader = Thread.currentThread().getContextClassLoader)

    sql(s"CREATE DATABASE IF NOT EXISTS $dbName")
    try {
      sql(s"USE $dbName")
      tableNames.foreach { name =>
        val partCols = tablePartitionColumns.getOrElse(name, Nil)
        val partClause =
          if (partCols.nonEmpty) s"PARTITIONED BY (${partCols.mkString(", ")})" else ""
        sql(s"CREATE TABLE `$name` (${tableColumns(name)}) USING parquet $partClause")
        spark.sessionState.catalog.alterTableStats(
          TableIdentifier(name, Some(dbName)), Some(TPCDSTableStats.sf100TableStats(name)))
      }

      withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.JOIN_REORDER_ENABLED.key -> "false",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> (10L * 1024 * 1024).toString,
        ratioKey -> "0.5") {
        // Logical pushdown queries (same-side and opposite-side).
        val aggQueries = Seq(
          ("tpcds", "q4"), ("tpcds", "q11"), ("tpcds", "q23a"), ("tpcds", "q23b"),
          ("tpcds", "q24a"), ("tpcds", "q24b"), ("tpcds", "q31"), ("tpcds", "q54"),
          ("tpcds", "q74"))
        aggQueries.foreach { case (dir, q) =>
          val df = sql(readTpcds(dir, q))
          val pushed = collectPartialAggs(df)
          assert(pushed.nonEmpty,
            s"Expected PartialAggregate in $q at ratio=0.5:\n" +
              df.queryExecution.optimizedPlan.treeString(verbose = false, addSuffix = true))
          if (q == "q54") {
            assert(pushed.exists(pa => pa.aggregateExpressions.nonEmpty && !isPureCountOne(pa)),
              s"Expected Q54 same-side PartialAggregate, got:\n${pushed.mkString("\n")}")
            withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
              val q54Smj = sql(readTpcds(dir, q))
              val pushedSmj = collectPartialAggs(q54Smj)
              assert(pushedSmj.exists(_.output.exists(_.name == "ss_customer_sk")),
                s"Expected Q54 depth-2 push onto store_sales, got:\n${pushedSmj.mkString("\n")}")
            }
          }
          if (q == "q24a" || q == "q24b") {
            assert(pushed.exists(isPureCountOne),
              s"Expected opposite-side PartialCount in $q")
            withSQLConf(
              SQLConf.CBO_ENABLED.key -> "false",
              SQLConf.PLAN_STATS_ENABLED.key -> "false",
              SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key -> "true",
              ratioKey -> "0.5") {
              val noCboHalf = sql(readTpcds(dir, q))
              val pas = collectPartialAggs(noCboHalf)
              assert(pas.nonEmpty && pas.forall(isPureCountOne),
                s"Expected only opposite-side PartialCount in $q under CBO_OFF 0.5, got:\n" +
                  pas.mkString("\n"))
              assert(pas.exists(_.output.exists(_.name == "ca_zip")),
                s"Expected customer_address PartialCount in $q under CBO_OFF 0.5, got:\n" +
                  pas.mkString("\n"))
            }
            withSQLConf(
              SQLConf.CBO_ENABLED.key -> "false",
              SQLConf.PLAN_STATS_ENABLED.key -> "false",
              SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key -> "false",
              ratioKey -> "0.5") {
              assert(collectPartialAggs(sql(readTpcds(dir, q))).isEmpty,
                s"Did not expect PartialAggregate in $q under CBO_OFF 0.5 without adaptive agg")
            }
            withSQLConf(
              SQLConf.CBO_ENABLED.key -> "false",
              SQLConf.PLAN_STATS_ENABLED.key -> "false",
              ratioKey -> "1.0") {
              val noCbo = sql(readTpcds(dir, q))
              val counted = collectPartialAggs(noCbo).filter(isPureCountOne)
              assert(counted.exists(_.output.exists(_.name == "ca_zip")),
                s"Expected customer_address PartialCount in $q under CBO_OFF 1.0, got:\n" +
                  counted.mkString("\n"))
            }
          }
          if (q == "q4" || q == "q11" || q == "q74") {
            withSQLConf(
              SQLConf.CBO_ENABLED.key -> "false",
              SQLConf.PLAN_STATS_ENABLED.key -> "false",
              SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key -> "true",
              ratioKey -> "0.5") {
              assert(collectPartialAggs(sql(readTpcds(dir, q))).isEmpty,
                s"Did not expect speculative PartialAggregate in $q under CBO_OFF 0.5")
            }
          }
        }

        // Physical pre-shuffle deduplication queries (LeftSemi, LeftAnti, ExistenceJoin, Union,
        // INTERSECT).
        val dedupQueries = Seq(
          ("tpcds", "q10"), ("tpcds-v2.7.0", "q10a"),
          ("tpcds-v2.7.0", "q14"), ("tpcds", "q14a"), ("tpcds", "q14b"),
          ("tpcds", "q35"), ("tpcds-v2.7.0", "q35a"),
          ("tpcds", "q69"))
        dedupQueries.foreach { case (dir, q) =>
          val df = sql(readTpcds(dir, q))
          assert(countPreShuffleDedupAggs(df.queryExecution.executedPlan) > 0,
            s"Expected pre-shuffle dedup in $q at ratio=0.5")
          if (q == "q10a" || q == "q35a" || q == "q69") {
            withSQLConf(
              SQLConf.CBO_ENABLED.key -> "false",
              SQLConf.PLAN_STATS_ENABLED.key -> "false",
              SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key -> "true",
              ratioKey -> "0.5") {
              assert(collectPartialAggs(sql(readTpcds(dir, q))).isEmpty,
                s"Did not expect speculative LeftSemi/LeftAnti PartialCount in $q under " +
                  "CBO_OFF 0.5")
            }
          }
        }
      }
    } finally {
      sql("USE default")
      sql(s"DROP DATABASE IF EXISTS $dbName CASCADE")
    }
  }
}
