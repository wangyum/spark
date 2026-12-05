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

import org.apache.spark.SparkRuntimeException
import org.apache.spark.sql.{DataFrame, QueryTest}
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.catalyst.plans.{Inner, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical.PartialAggregate
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.execution.{CoalescedPartitionSpec, LocalTableScanExec, SparkPlan, UnionExec}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanHelper, AQEShuffleReadExec, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.exchange.{ENSURE_REQUIREMENTS, ReusedExchangeExec, ShuffleExchangeExec}
import org.apache.spark.sql.execution.joins.SortMergeJoinExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.IntegerType

class InsertPartialDeduplicationSuite
  extends QueryTest
  with SharedSparkSession
  with AdaptiveSparkPlanHelper {

  private def withDedupConf(
      aqe: Boolean = true,
      cbo: Boolean = true,
      ratio: Double = 0.5,
      broadcastThreshold: Long = -1L,
      extra: Seq[(String, String)] = Nil)(f: => Unit): Unit = {
    withSQLConf(
      (Seq(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> s"$aqe",
        SQLConf.CBO_ENABLED.key -> s"$cbo",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> s"$broadcastThreshold",
        SQLConf.PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN_ENABLED.key -> "true",
        SQLConf.PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN_MAX_REDUCTION_RATIO.key -> s"$ratio",
        SQLConf.REPLACE_HASH_WITH_SORT_AGG_ENABLED.key -> "false") ++ extra): _*)(f)
  }

  private def runBaseline(query: String): Seq[org.apache.spark.sql.Row] = {
    withSQLConf(
      SQLConf.PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN_ENABLED.key -> "false",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      sql(query).collect().toSeq
    }
  }

  private def countPreShuffleDedup(plan: SparkPlan): Int = {
    def unwrapCodegen(p: SparkPlan): SparkPlan = p match {
      case w: org.apache.spark.sql.execution.WholeStageCodegenExec => unwrapCodegen(w.child)
      case other => other
    }
    // Count pre-shuffle group-only deduplications placed below joins (excluding any top-level
    // `SELECT DISTINCT`'s own partial aggregation above the join).
    val joins = collect(plan) {
      case j: org.apache.spark.sql.execution.joins.BaseJoinExec => j
    }
    val seen = scala.collection.mutable.HashSet.empty[ShuffleExchangeExec]
    joins.flatMap(_.children).foreach { child =>
      collect(child) { case s: ShuffleExchangeExec => seen += s }
    }
    seen.map(s => unwrapCodegen(s.child)).count {
      case agg: BaseAggregateExec =>
        agg.aggregateExpressions.isEmpty && agg.requiredChildDistributionExpressions.isEmpty
      case _ => false
    }
  }

  private def saveAnalyzed(df: DataFrame, name: String): Unit = {
    df.write.mode("overwrite").saveAsTable(name)
    sql(s"ANALYZE TABLE $name COMPUTE STATISTICS FOR ALL COLUMNS")
  }

  test("LeftSemi, LeftAnti, and NOT IN deduplicate right shuffle with NULLs and empty inputs") {
    withTable("ipd_l", "ipd_r", "ipd_r_null", "ipd_r_empty") {
      saveAnalyzed(
        spark.range(0, 100, 1, 4).selectExpr("(id % 20) as k", "id as v"), "ipd_l")
      saveAnalyzed(
        spark.range(0, 200, 1, 4).selectExpr("(id % 10) as k", "(id % 5) as g"), "ipd_r")
      saveAnalyzed(
        spark.range(0, 100, 1, 4).selectExpr(
          "CASE WHEN id % 10 = 0 THEN NULL ELSE (id % 8) END as k"),
        "ipd_r_null")
      saveAnalyzed(
        spark.range(0, 0, 1, 2).selectExpr("cast(id as bigint) as k"), "ipd_r_empty")

      val queries = Seq(
        "SELECT l.k, l.v FROM ipd_l l LEFT SEMI JOIN ipd_r r ON l.k = r.k",
        "SELECT l.k, l.v FROM ipd_l l LEFT ANTI JOIN ipd_r r ON l.k = r.k",
        "SELECT l.k, l.v FROM ipd_l l WHERE l.k NOT IN (SELECT k FROM ipd_r)",
        "SELECT l.k, l.v FROM ipd_l l WHERE l.k NOT IN (SELECT k FROM ipd_r_null)",
        "SELECT l.k, l.v FROM ipd_l l WHERE l.k NOT IN (SELECT k FROM ipd_r_empty)")

      for (aqe <- Seq(true, false); cbo <- Seq(true, false)) {
        withDedupConf(aqe = aqe, cbo = cbo, extra = Seq(
          SQLConf.NULL_AWARE_ANTI_JOIN_BROADCAST_THRESHOLD.key -> "0")) {
          queries.foreach { q =>
            val base = runBaseline(q)
            val df = sql(q)
            checkAnswer(df, base)
            // Pure physical deduplication leaves the logical plan free of PartialAggregate.
            assert(!df.queryExecution.optimizedPlan.exists(_.isInstanceOf[PartialAggregate]))
          }
          val semiDf = sql(queries.head)
          semiDf.collect()
          assert(countPreShuffleDedup(semiDf.queryExecution.executedPlan) === 1,
            s"expected pre-shuffle dedup on LeftSemi right side (aqe=$aqe, cbo=$cbo):\n" +
              semiDf.queryExecution.executedPlan)
        }
      }
    }
  }

  test("DISTINCT, single/multi COUNT(DISTINCT), and mixed DISTINCT + MIN over outer/cross joins") {
    withTable("ipd_a", "ipd_b") {
      saveAnalyzed(
        spark.range(0, 200, 1, 4).selectExpr(
          "(id % 10) as k", "(id % 5) as a1", "(id % 4) as a2"),
        "ipd_a")
      saveAnalyzed(
        spark.range(0, 200, 1, 4).selectExpr(
          "(id % 10) as k", "(id % 6) as b1", "(id % 3) as b2"),
        "ipd_b")

      val queries = Seq(
        "SELECT DISTINCT a.a1, b.b1 FROM ipd_a a INNER JOIN ipd_b b ON a.k = b.k",
        "SELECT DISTINCT a.a1, b.b1 FROM ipd_a a LEFT OUTER JOIN ipd_b b ON a.k = b.k",
        "SELECT DISTINCT a.a1, b.b1 FROM ipd_a a FULL OUTER JOIN ipd_b b ON a.k = b.k",
        "SELECT b.b1, COUNT(DISTINCT a.a1) FROM ipd_a a LEFT OUTER JOIN ipd_b b " +
          "ON a.k = b.k GROUP BY b.b1",
        "SELECT b.b1, COUNT(DISTINCT a.a1), COUNT(DISTINCT a.a2) " +
          "FROM ipd_a a INNER JOIN ipd_b b ON a.k = b.k GROUP BY b.b1",
        "SELECT b.b1, COUNT(DISTINCT a.a1), MIN(a.a2) " +
          "FROM ipd_a a LEFT OUTER JOIN ipd_b b ON a.k = b.k GROUP BY b.b1")

      for (aqe <- Seq(true, false)) {
        withDedupConf(aqe = aqe) {
          queries.foreach { q =>
            val base = runBaseline(q)
            val df = sql(q)
            checkAnswer(df, base)
            assert(countPreShuffleDedup(df.queryExecution.executedPlan) === 2,
              s"expected pre-shuffle dedup on both join shuffles (aqe=$aqe) for $q:\n" +
                df.queryExecution.executedPlan)
          }
        }
      }
    }
  }

  test("Q95-style expanding LeftSemi: co-partitioned reuse and multi-level stacked dedup") {
    withTable("ipd_ws", "ipd_outer") {
      saveAnalyzed(
        spark.range(0, 300, 1, 4).selectExpr(
          "(id % 15) as ord", "(id % 10) as k", "(id % 3) as wh"),
        "ipd_ws")
      saveAnalyzed(
        spark.range(0, 100, 1, 4).selectExpr("(id % 20) as ord", "id as v"),
        "ipd_outer")

      // 1. Co-partitioned same join key (`ord`): EnsureRequirements elides the intermediate
      //    shuffle; `InsertPartialDeduplication` deduplicates the inner `ipd_ws` shuffle and
      //    `ReusedExchange` reuses it across both self-join sides.
      val sameKeyQ =
        """
          |SELECT o.ord, COUNT(*)
          |FROM ipd_outer o
          |WHERE o.ord IN (
          |  SELECT ws1.ord
          |  FROM ipd_ws ws1
          |  JOIN ipd_ws ws2 ON ws1.ord = ws2.ord AND ws1.wh <> ws2.wh
          |)
          |GROUP BY o.ord
        """.stripMargin
      val sameKeyBase = runBaseline(sameKeyQ)
      for (aqe <- Seq(true, false)) {
        withDedupConf(aqe = aqe, cbo = false) {
          val df = sql(sameKeyQ)
          checkAnswer(df, sameKeyBase)
          assert(countPreShuffleDedup(df.queryExecution.executedPlan) === 1,
            s"expected deduplicated self-join shuffle reused (aqe=$aqe):\n" +
              df.queryExecution.executedPlan)
        }
      }

      // 2. Different inner (`k`) vs outer (`ord`) join keys: BOTH the inner self-join shuffle and
      //    the intermediate post-join shuffle feeding LeftSemi get stacked deduplication.
      val diffKeyQ =
        """
          |SELECT o.ord, COUNT(*)
          |FROM ipd_outer o
          |WHERE o.ord IN (
          |  SELECT ws1.ord
          |  FROM ipd_ws ws1
          |  JOIN ipd_ws ws2 ON ws1.k = ws2.k AND ws1.wh <> ws2.wh
          |)
          |GROUP BY o.ord
        """.stripMargin
      val diffKeyBase = runBaseline(diffKeyQ)
      for (aqe <- Seq(true, false)) {
        withDedupConf(aqe = aqe, cbo = false) {
          val df = sql(diffKeyQ)
          checkAnswer(df, diffKeyBase)
          assert(countPreShuffleDedup(df.queryExecution.executedPlan) >= 2,
            s"expected stacked dedup on both inner and outer LeftSemi shuffles (aqe=$aqe):\n" +
              df.queryExecution.executedPlan)
        }
      }
    }
  }

  test("LeftSingle scalar subquery right side is never deduplicated") {
    withTable("ipd_ls_l", "ipd_ls_r") {
      saveAnalyzed(
        spark.range(0, 10, 1, 2).selectExpr("id as k"), "ipd_ls_l")
      // Duplicate identical rows for k = 1 must still raise SCALAR_SUBQUERY_TOO_MANY_ROWS.
      saveAnalyzed(
        spark.createDataFrame(Seq((1L, 10L), (1L, 10L), (2L, 20L))).toDF("k", "v"),
        "ipd_ls_r")

      val q =
        """
          |SELECT DISTINCT (SELECT r.v FROM ipd_ls_r r WHERE r.k = l.k)
          |FROM ipd_ls_l l
        """.stripMargin
      withDedupConf(aqe = false, cbo = false) {
        val e = intercept[SparkRuntimeException] {
          sql(q).collect()
        }
        assert(e.getCondition === "SCALAR_SUBQUERY_TOO_MANY_ROWS")
      }
    }
  }

  test("Preserves ReuseExchange on shared shuffles and skips BHJ, bucketed joins, and bypass") {
    withTable("ipd_shared", "ipd_other", "ipd_b1", "ipd_b2") {
      saveAnalyzed(
        spark.range(0, 200, 1, 4).selectExpr("(id % 10) as k"), "ipd_shared")
      saveAnalyzed(
        spark.range(0, 200, 1, 4).selectExpr("(id % 10) as k", "id as v"), "ipd_other")

      // 1. Exchange shared between a LeftSemi right side (dup-agnostic) and an Inner join
      //    (non-dup-agnostic): `InsertPartialDeduplication` skips it so ReuseExchange survives.
      val mixedReuseQ =
        """
          |SELECT o.k FROM ipd_other o LEFT SEMI JOIN ipd_shared s ON o.k = s.k
          |UNION ALL
          |SELECT o.k FROM ipd_other o INNER JOIN ipd_shared s ON o.k = s.k
        """.stripMargin
      withDedupConf(aqe = false, cbo = false, extra = Seq(
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true")) {
        val df = sql(mixedReuseQ)
        checkAnswer(df, runBaseline(mixedReuseQ))
        val reused = collect(df.queryExecution.executedPlan) {
          case r: ReusedExchangeExec => r
        }
        assert(reused.nonEmpty,
          s"expected ReuseExchange preserved across mixed consumers:\n" +
            df.queryExecution.executedPlan)
        assert(countPreShuffleDedup(df.queryExecution.executedPlan) === 0,
          s"shared non-dedup exchange must not be wrapped:\n${df.queryExecution.executedPlan}")
      }

      // 2. Exchange shared ONLY between two dup-agnostic consumers: BOTH wrap identically and
      //    still share ReusedExchangeExec.
      val bothDedupQ =
        """
          |SELECT o.k FROM ipd_other o LEFT SEMI JOIN ipd_shared s ON o.k = s.k
          |UNION ALL
          |SELECT o.k FROM ipd_other o LEFT ANTI JOIN ipd_shared s ON o.k = s.k
        """.stripMargin
      withDedupConf(aqe = false, cbo = false, extra = Seq(
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true")) {
        val df = sql(bothDedupQ)
        checkAnswer(df, runBaseline(bothDedupQ))
        val reused = collect(df.queryExecution.executedPlan) {
          case r: ReusedExchangeExec => r
        }
        assert(reused.nonEmpty,
          s"expected ReuseExchange preserved when all consumers are dup-agnostic:\n" +
            df.queryExecution.executedPlan)
        assert(countPreShuffleDedup(df.queryExecution.executedPlan) === 1,
          s"expected deduplicated exchange shared via ReuseExchange:\n" +
            df.queryExecution.executedPlan)
      }

      // 3. BroadcastHashJoin (no ShuffleExchangeExec): skipped cleanly.
      withDedupConf(aqe = false, cbo = false, broadcastThreshold = 10L * 1024 * 1024) {
        val df = sql("SELECT o.k FROM ipd_other o LEFT SEMI JOIN ipd_shared s ON o.k = s.k")
        checkAnswer(df, runBaseline(
          "SELECT o.k FROM ipd_other o LEFT SEMI JOIN ipd_shared s ON o.k = s.k"))
        assert(countPreShuffleDedup(df.queryExecution.executedPlan) === 0)
      }

      // 4. Bucketed join (zero shuffles after EnsureRequirements): skipped cleanly.
      spark.range(0, 200, 1, 4).selectExpr("(id % 10) as k", "id as v")
        .write.mode("overwrite").bucketBy(4, "k").sortBy("k").saveAsTable("ipd_b1")
      spark.range(0, 200, 1, 4).selectExpr("(id % 10) as k")
        .write.mode("overwrite").bucketBy(4, "k").sortBy("k").saveAsTable("ipd_b2")
      withDedupConf(aqe = false, cbo = false, extra = Seq(
        SQLConf.BUCKETING_ENABLED.key -> "true")) {
        val df = sql("SELECT l.k FROM ipd_b1 l LEFT SEMI JOIN ipd_b2 r ON l.k = r.k")
        checkAnswer(df, runBaseline(
          "SELECT l.k FROM ipd_b1 l LEFT SEMI JOIN ipd_b2 r ON l.k = r.k"))
        assert(collect(df.queryExecution.executedPlan) {
          case s: ShuffleExchangeExec => s
        }.isEmpty)
        assert(countPreShuffleDedup(df.queryExecution.executedPlan) === 0)
      }

      // 5. Non-join SELECT DISTINCT with BYPASS_PARTIAL_AGGREGATION=true is never re-wrapped.
      withDedupConf(aqe = false, cbo = false, extra = Seq(
        SQLConf.BYPASS_PARTIAL_AGGREGATION.key -> "true")) {
        val df = sql("SELECT DISTINCT k FROM ipd_shared")
        df.collect()
        assert(countPreShuffleDedup(df.queryExecution.executedPlan) === 0,
          s"non-join DISTINCT with bypassPartialAggregation must stay bypassed:\n" +
            df.queryExecution.executedPlan)
      }
    }
  }

  test("Skips floating-point (-0.0/0.0) and non-binary collated keys safely") {
    withTable("ipd_fp_l", "ipd_fp_r", "ipd_col_l", "ipd_col_r") {
      saveAnalyzed(
        spark.createDataFrame(Seq((1, -0.0), (1, 0.0), (2, Double.NaN))).toDF("k", "d"),
        "ipd_fp_l")
      saveAnalyzed(
        spark.createDataFrame(Seq((1, 0.0), (1, -0.0))).toDF("k", "d"),
        "ipd_fp_r")
      val fpQ =
        "SELECT DISTINCT CAST(l.d AS STRING) FROM ipd_fp_l l JOIN ipd_fp_r r ON l.k = r.k"
      withDedupConf(aqe = false, cbo = false) {
        val df = sql(fpQ)
        checkAnswer(df, runBaseline(fpQ))
        // Left side carries Double `d` (distinguishable via CAST AS STRING) -> skipped.
        // Right side only needs Int `k` after ColumnPruning -> safely deduplicated.
        assert(countPreShuffleDedup(df.queryExecution.executedPlan) === 1)
      }

      sql("CREATE TABLE ipd_col_l (k INT, s STRING COLLATE UTF8_LCASE) USING parquet")
      sql("CREATE TABLE ipd_col_r (k INT, s STRING COLLATE UTF8_LCASE) USING parquet")
      sql("INSERT INTO ipd_col_l VALUES (1, 'a'), (1, 'A'), (1, 'a')")
      sql("INSERT INTO ipd_col_r VALUES (1, 'a'), (1, 'A')")
      val colQ =
        "SELECT DISTINCT ascii(l.s) FROM ipd_col_l l JOIN ipd_col_r r ON l.k = r.k"
      withDedupConf(aqe = false, cbo = false) {
        val df = sql(colQ)
        checkAnswer(df, runBaseline(colQ))
        assert(countPreShuffleDedup(df.queryExecution.executedPlan) === 1)
      }
    }
  }

  test("Traverses top-level BHJ into deeper SMJ and preserves empty cross/semi/anti semantics") {
    withTable("ipd_f1", "ipd_f2", "ipd_dim") {
      saveAnalyzed(
        spark.range(0, 120, 1, 4).selectExpr(
          "(id % 10) as k", "(id % 5) as dk", "(id % 6) as v"), "ipd_f1")
      saveAnalyzed(
        spark.range(0, 120, 1, 4).selectExpr("(id % 10) as k", "(id % 4) as w"), "ipd_f2")
      saveAnalyzed(
        spark.range(0, 5, 1, 2).selectExpr("id as dk", "concat('g', id) as g"), "ipd_dim")

      val qCountDistinct =
        """
          |SELECT /*+ BROADCAST(d) */ d.g, COUNT(DISTINCT f1.v)
          |FROM (ipd_f1 f1 JOIN ipd_f2 f2 ON f1.k = f2.k)
          |JOIN ipd_dim d ON f1.dk = d.dk
          |GROUP BY d.g
        """.stripMargin
      val qLeftOuterDistinct =
        """
          |SELECT /*+ BROADCAST(d) */ DISTINCT d.g, f1.v, COALESCE(f2.w, -1)
          |FROM (ipd_f1 f1 LEFT OUTER JOIN ipd_f2 f2 ON f1.k = f2.k)
          |JOIN ipd_dim d ON f1.dk = d.dk
        """.stripMargin
      withDedupConf(aqe = false, cbo = false) {
        Seq(qCountDistinct, qLeftOuterDistinct).foreach { q =>
          val df = sql(q)
          checkAnswer(df, runBaseline(q))
          assert(countPreShuffleDedup(df.queryExecution.executedPlan) === 2)
        }

        // Empty-output cross/semi/anti right side must never fabricate a row.
        val emptyCross = sql("SELECT DISTINCT f1.k FROM ipd_f1 f1 CROSS JOIN " +
          "(SELECT * FROM ipd_dim WHERE dk = 999)")
        checkAnswer(emptyCross, Nil)
        val emptySemi = sql("SELECT f1.k FROM ipd_f1 f1 LEFT SEMI JOIN " +
          "(SELECT * FROM ipd_dim WHERE dk = 999) ON true")
        checkAnswer(emptySemi, Nil)
        val emptyAnti = sql("SELECT DISTINCT f1.dk FROM ipd_f1 f1 LEFT ANTI JOIN " +
          "(SELECT * FROM ipd_dim WHERE dk = 999) ON true")
        checkAnswer(emptyAnti, (0L until 5L).map(org.apache.spark.sql.Row(_)))
      }
    }
  }

  test("Respects CBO reduction ratio, unique-key gating, and ReplaceHashWithSortAgg upgrade") {
    withTable("ipd_cbo_l", "ipd_cbo_uniq", "ipd_cbo_high", "ipd_cbo_low") {
      saveAnalyzed(
        spark.range(0, 200, 1, 4).selectExpr("(id % 20) as k", "id as v"), "ipd_cbo_l")
      saveAnalyzed(
        spark.range(0, 200, 1, 4).selectExpr("id as k"), "ipd_cbo_uniq")
      saveAnalyzed(
        spark.range(0, 200, 1, 4).selectExpr("(id % 160) as k"), "ipd_cbo_high")
      saveAnalyzed(
        spark.range(0, 200, 1, 4).selectExpr("(id % 10) as k"), "ipd_cbo_low")

      withDedupConf(aqe = false, cbo = true, ratio = 0.5) {
        val uniqDf = sql("SELECT l.k, l.v FROM ipd_cbo_l l LEFT SEMI JOIN ipd_cbo_uniq r " +
          "ON l.k = r.k")
        assert(countPreShuffleDedup(uniqDf.queryExecution.executedPlan) === 0,
          s"unique right side must be skipped under CBO:\n${uniqDf.queryExecution.executedPlan}")
        checkAnswer(uniqDf, runBaseline(
          "SELECT l.k, l.v FROM ipd_cbo_l l LEFT SEMI JOIN ipd_cbo_uniq r ON l.k = r.k"))

        val highDf = sql("SELECT l.k, l.v FROM ipd_cbo_l l LEFT SEMI JOIN ipd_cbo_high r " +
          "ON l.k = r.k")
        assert(countPreShuffleDedup(highDf.queryExecution.executedPlan) === 0,
          s"high-NDV right side (0.8 > 0.5) must be skipped under CBO:\n" +
            highDf.queryExecution.executedPlan)
        checkAnswer(highDf, runBaseline(
          "SELECT l.k, l.v FROM ipd_cbo_l l LEFT SEMI JOIN ipd_cbo_high r ON l.k = r.k"))

        val lowDf = sql("SELECT l.k, l.v FROM ipd_cbo_l l LEFT SEMI JOIN ipd_cbo_low r " +
          "ON l.k = r.k")
        assert(countPreShuffleDedup(lowDf.queryExecution.executedPlan) === 1,
          s"low-NDV right side (0.05 <= 0.5) must deduplicate:\n" +
            lowDf.queryExecution.executedPlan)
        checkAnswer(lowDf, runBaseline(
          "SELECT l.k, l.v FROM ipd_cbo_l l LEFT SEMI JOIN ipd_cbo_low r ON l.k = r.k"))
      }

      // Already-aggregated right side is skipped even with CBO off (no extra HashAggregateExec).
      withDedupConf(aqe = false, cbo = false) {
        val alreadyAggQ =
          "SELECT l.k, l.v FROM ipd_cbo_l l LEFT SEMI JOIN " +
            "(SELECT DISTINCT k FROM ipd_cbo_low) r ON l.k = r.k"
        val baseAggCount = withSQLConf(
          SQLConf.PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN_ENABLED.key -> "false",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
          collect(sql(alreadyAggQ).queryExecution.executedPlan) {
            case a: BaseAggregateExec => a
          }.size
        }
        val df = sql(alreadyAggQ)
        val actualAggCount = collect(df.queryExecution.executedPlan) {
          case a: BaseAggregateExec => a
        }.size
        assert(actualAggCount === baseAggCount)
        checkAnswer(df, runBaseline(alreadyAggQ))
      }

      // With REPLACE_HASH_WITH_SORT_AGG_ENABLED=true, a pre-sorted shuffle input upgrades the
      // inserted group-only HashAggregateExec to a zero-memory streaming SortAggregateExec.
      // SMJ on (k, k2) outputs [k ASC, k2 ASC] ordering while HashPartitioning(k, k2) does not
      // satisfy ClusteredDistribution(k), forcing a ShuffleExchangeExec on `k` over sorted input.
      withTable("ipd_sort_a", "ipd_sort_b") {
        saveAnalyzed(
          spark.range(0, 200, 1, 4).selectExpr("(id % 10) as k", "(id % 3) as k2"), "ipd_sort_a")
        saveAnalyzed(
          spark.range(0, 200, 1, 4).selectExpr("(id % 10) as k", "(id % 3) as k2"), "ipd_sort_b")
        withDedupConf(aqe = false, cbo = false, extra = Seq(
          SQLConf.REPLACE_HASH_WITH_SORT_AGG_ENABLED.key -> "true")) {
          val sortedQ =
            """
              |SELECT l.k, l.v
              |FROM ipd_cbo_l l
              |LEFT SEMI JOIN (
              |  SELECT /*+ MERGE(a, b) */ a.k
              |  FROM ipd_sort_a a JOIN ipd_sort_b b ON a.k = b.k AND a.k2 = b.k2
              |) r ON l.k = r.k
            """.stripMargin
          val df = sql(sortedQ)
          checkAnswer(df, runBaseline(sortedQ))
          val sortDedup = collect(df.queryExecution.executedPlan) {
            case s: ShuffleExchangeExec => s.child
          }.exists(_.exists {
            case sa: SortAggregateExec =>
              sa.aggregateExpressions.isEmpty && sa.requiredChildDistributionExpressions.isEmpty
            case _ => false
          })
          assert(sortDedup,
            s"expected ReplaceHashWithSortAgg to upgrade sorted pre-shuffle dedup:\n" +
              df.queryExecution.executedPlan)
        }
      }
    }
  }

  test("Materialized AQE ShuffleQueryStageExec in non-dedup branch protects matching exchange") {
    val lk = AttributeReference("lk", IntegerType)()
    val rk1 = AttributeReference("rk1", IntegerType)()
    val rk2 = AttributeReference("rk2", IntegerType)()
    val leftScan = LocalTableScanExec(Seq(lk), Nil, None)
    val sharedScan1 = LocalTableScanExec(Seq(rk1), Nil, None)
    val sharedScan2 = LocalTableScanExec(Seq(rk2), Nil, None)
    val shuf1 = ShuffleExchangeExec(HashPartitioning(Seq(rk1), 4), sharedScan1, ENSURE_REQUIREMENTS)
    val shuf2 = ShuffleExchangeExec(HashPartitioning(Seq(rk2), 4), sharedScan2, ENSURE_REQUIREMENTS)
    val materializedStage = ShuffleQueryStageExec(0, shuf1, shuf1.canonicalized)
    val nonDedupBranch = SortMergeJoinExec(
      Seq(lk), Seq(rk1), Inner, None,
      ShuffleExchangeExec(HashPartitioning(Seq(lk), 4), leftScan, ENSURE_REQUIREMENTS),
      AQEShuffleReadExec(materializedStage, Seq(CoalescedPartitionSpec(0, 1))))
    val dedupBranch = SortMergeJoinExec(
      Seq(lk), Seq(rk2), LeftSemi, None,
      ShuffleExchangeExec(HashPartitioning(Seq(lk), 4), leftScan, ENSURE_REQUIREMENTS),
      shuf2)
    val root = UnionExec(Seq(nonDedupBranch, dedupBranch))

    withDedupConf(aqe = true, cbo = false) {
      val rewritten = InsertPartialDeduplication(root).asInstanceOf[UnionExec]
      val rightOfSemi = rewritten.children(1).asInstanceOf[SortMergeJoinExec].right
      // `shuf2` matches materialized `materializedStage` in the non-dedup Inner branch, so it must
      // not be wrapped with HashAggregateExec (preserving AQE stageCache reuse).
      assert(rightOfSemi === shuf2,
        s"expected matching exchange to stay unwrapped for AQE stage reuse:\n$rewritten")
    }
  }
}
