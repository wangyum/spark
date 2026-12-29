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

package org.apache.spark.sql.execution.window

import org.apache.spark.{SparkConf, TaskContextImpl}
import org.apache.spark.memory.{MemoryMode, TaskMemoryManager, TestMemoryManager}
import org.apache.spark.serializer.KryoSerializer
import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Ascending, AttributeReference, Descending, Rand, RowNumber, SortOrder, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.execution.{
  LocalTableScanExec, ReplaceSortWithHashWindowGroupLimit, SortExec}
import org.apache.spark.sql.execution.adaptive.{
  AdaptiveSparkPlanHelper, DisableAdaptiveExecutionSuite, EnableAdaptiveExecutionSuite}
import org.apache.spark.sql.execution.exchange.ShuffleExchangeLike
import org.apache.spark.sql.functions.{lit, repeat}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{DataType, IntegerType, LongType, StringType}
import org.apache.spark.unsafe.types.UTF8String

abstract class HashWindowGroupLimitSuiteBase
    extends QueryTest
    with SharedSparkSession
    with AdaptiveSparkPlanHelper {

  import testImplicits._

  private def partialLimits(df: DataFrame): Seq[WindowGroupLimitExec] = {
    collect(df.queryExecution.executedPlan) {
      case w: WindowGroupLimitExec if w.mode == Partial || w.mode == PartialHash => w
    }
  }

  private def checkMatchesSortBaseline(query: String, extraConfs: (String, String)*): DataFrame = {
    val baseline = withSQLConf(
      (extraConfs :+ (SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_ENABLED.key -> "false")): _*) {
      sql(query).collect()
    }
    withSQLConf(
      (extraConfs :+ (SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_ENABLED.key -> "true")): _*) {
      val q = sql(query)
      checkAnswer(q, baseline)
      q
    }
  }

  test("Plan shape: PartialHash mode in EXPLAIN without map-side SortExec for top-1 RowNumber") {
    withTempView("t") {
      Seq(
        (1, 10, "a"), (1, 20, "b"), (2, 5, "c"), (2, 15, "d")
      ).toDF("k", "ts", "payload").repartition(2).createOrReplaceTempView("t")

      val top1Query =
        """
          |SELECT k, ts, payload FROM t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1
          |""".stripMargin

      withSQLConf(
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_ENABLED.key -> "true") {
        val df = sql(top1Query)
        checkAnswer(df, Seq(Row(1, 20, "b"), Row(2, 15, "d")))
        val partials = partialLimits(df)
        assert(partials.size == 1,
          s"Expected 1 partial WindowGroupLimitExec:\n${df.queryExecution}")
        assert(partials.head.mode == PartialHash)
        assert(df.queryExecution.executedPlan.toString.contains("PartialHash"),
          s"Expected PartialHash visible in EXPLAIN:\n${df.queryExecution.executedPlan}")
        assert(collect(partials.head.child) { case s: SortExec => s }.isEmpty,
          s"Expected no SortExec below PartialHash:\n${df.queryExecution.executedPlan}")
      }

      // Disabled via config -> falls back to sort-based Partial.
      withSQLConf(
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_ENABLED.key -> "false") {
        val df = sql(top1Query)
        checkAnswer(df, Seq(Row(1, 20, "b"), Row(2, 15, "d")))
        val partials = partialLimits(df)
        assert(partials.size == 1)
        assert(partials.head.mode == Partial)
        assert(collect(partials.head.child) { case s: SortExec => s }.nonEmpty)
      }

      // Non-eligible cases: limit > 1, RANK, DENSE_RANK.
      Seq(
        "SELECT k, ts FROM t QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) <= 2",
        "SELECT k, ts FROM t QUALIFY RANK() OVER (PARTITION BY k ORDER BY ts DESC) = 1",
        "SELECT k, ts FROM t QUALIFY DENSE_RANK() OVER (PARTITION BY k ORDER BY ts DESC) = 1"
      ).foreach { q =>
        withSQLConf(
          SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
          SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_ENABLED.key -> "true") {
          val df = sql(q)
          df.collect()
          val partials = partialLimits(df)
          assert(partials.size == 1)
          assert(partials.head.mode == Partial, s"Expected sort fallback for: $q")
        }
      }

      // Nondeterministic orderSpec is not eligible for PartialHash.
      val kAttr = AttributeReference("k", IntegerType)()
      val scan = LocalTableScanExec(Seq(kAttr), Nil, None)
      val plan = WindowGroupLimitExec(
        Seq(kAttr), Seq(SortOrder(Rand(0), Ascending)), RowNumber(), 1, Partial, scan)
      withSQLConf(SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_ENABLED.key -> "true") {
        val rewritten = ReplaceSortWithHashWindowGroupLimit(plan)
          .asInstanceOf[WindowGroupLimitExec]
        assert(rewritten.mode == Partial)
        assert(rewritten.requiredChildOrdering.head.nonEmpty)
      }

      // Immutable plan state: once prepared, flipping the config before execution must not alter
      // the planned mode or create an ordering mismatch.
      val plannedDf = withSQLConf(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_ENABLED.key -> "true") {
        val df = sql(top1Query)
        df.queryExecution.executedPlan
        df
      }
      withSQLConf(SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_ENABLED.key -> "false") {
        checkAnswer(plannedDf, Seq(Row(1, 20, "b"), Row(2, 15, "d")))
        val partials = partialLimits(plannedDf)
        assert(partials.size == 1 && partials.head.mode == PartialHash)
      }
    }
  }

  test("Correctness: NULL keys, ordering directions, empty input, composite keys, running sum") {
    withTempView("t", "empty_t") {
      Seq[(Integer, String, Integer, String)](
        (1, "x", 10, "short"),
        (1, "x", 30, "a_much_longer_string_payload_for_reallocation"),
        (1, "x", 20, "mid"),
        (1, "x", null, "null_ts"),
        (1, null, 5, "p_null_1"),
        (1, null, 15, "p_null_2"),
        (null, "x", 7, "k1_null_1"),
        (null, "x", 99, "k1_null_2"),
        (null, null, 1, "both_null_1"),
        (null, null, 2, "both_null_2"),
        (2, "y", 50, "only_row")
      ).toDF("k1", "k2", "ts", "payload").repartition(3).createOrReplaceTempView("t")

      Seq.empty[(Int, Int, String)].toDF("k", "ts", "payload").createOrReplaceTempView("empty_t")

      Seq(
        """
          |SELECT k1, ts, payload FROM t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k1 ORDER BY ts DESC NULLS LAST) = 1
          |""".stripMargin,
        """
          |SELECT k1, k2, ts, payload FROM t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k1, k2 ORDER BY ts DESC NULLS LAST) = 1
          |""".stripMargin,
        """
          |SELECT k1, k2, ts, payload FROM t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k1, k2 ORDER BY ts DESC NULLS FIRST) = 1
          |""".stripMargin,
        """
          |SELECT k1, k2, ts, payload FROM t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k1, k2 ORDER BY ts ASC NULLS FIRST) = 1
          |""".stripMargin,
        """
          |SELECT k1, k2, ts, s FROM (
          |  SELECT k1, k2, ts,
          |         ROW_NUMBER() OVER (PARTITION BY k1, k2 ORDER BY ts DESC NULLS LAST) AS rn,
          |         SUM(ts) OVER (
          |           PARTITION BY k1, k2 ORDER BY ts DESC NULLS LAST
          |           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s
          |  FROM t
          |) WHERE rn = 1
          |""".stripMargin,
        """
          |SELECT k, ts, payload FROM empty_t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1
          |""".stripMargin
      ).foreach { q =>
        val df = checkMatchesSortBaseline(q, SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100")
        assert(partialLimits(df).forall(_.mode == PartialHash))
      }

      // Also verify usePartitionEvaluator = false path.
      val dfNoEval = checkMatchesSortBaseline(
        """
          |SELECT k1, k2, ts, payload FROM t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k1, k2 ORDER BY ts DESC NULLS LAST) = 1
          |""".stripMargin,
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        SQLConf.USE_PARTITION_EVALUATOR.key -> "false")
      assert(partialLimits(dfNoEval).head.mode == PartialHash)
    }
  }

  test("Correctness: ByteType and ShortType single-long-key partition columns") {
    withTempView("byte_short_t") {
      // Values fit both TINYINT and SMALLINT ranges so the CAST itself never overflows under
      // either ANSI setting, and only exercises SingleLongTop1Map's KEY_BYTE/KEY_SHORT dispatch
      // (otherwise untested, since every other single-long-key test here uses an Integer/Long
      // column), not an unrelated cast-overflow error.
      Seq((1, 10, "a"), (1, 20, "b"), (2, 5, "c"), (2, 15, "d"), (-5, 1, "e"), (-5, 2, "f"))
        .toDF("k", "ts", "payload").repartition(2).createOrReplaceTempView("byte_short_t")

      Seq("BYTE", "SHORT").foreach { castType =>
        val query =
          s"""
             |SELECT kb, ts, payload FROM (
             |  SELECT CAST(k AS $castType) AS kb, ts, payload FROM byte_short_t
             |)
             |QUALIFY ROW_NUMBER() OVER (PARTITION BY kb ORDER BY ts DESC) = 1
             |""".stripMargin
        Seq(true, false).foreach { ansiEnabled =>
          val df = checkMatchesSortBaseline(
            query,
            SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
            SQLConf.ANSI_ENABLED.key -> ansiEnabled.toString)
          val partials = partialLimits(df)
          assert(partials.size == 1 && partials.head.mode == PartialHash,
            s"Expected PartialHash for CAST(k AS $castType) partition key " +
              s"(ANSI = $ansiEnabled):\n${df.queryExecution}")
        }
      }
    }
  }

  test("Correctness: variable-length values growing and shrinking in place") {
    withTempView("varlen") {
      val rows = (1 to 200).flatMap { k =>
        Seq(
          (k, 1, "s", Array(1), Array[Byte](1)),
          (k, 2, "x" * 200, Array(1, 2, 3, 4, 5), Array.fill[Byte](128)(2)),
          (k, 3, "tiny", Array(9), Array[Byte](3)),
          (k, 4, "y" * 512, (1 to 30).toArray, Array.fill[Byte](300)(4)),
          (k, 5, "z" * 10, Array(7, 8), Array[Byte](5))
        )
      }
      rows.toDF("k", "ts", "str", "arr", "bin").coalesce(1).createOrReplaceTempView("varlen")

      val df = checkMatchesSortBaseline(
        """
          |SELECT k, ts, str, arr, bin FROM varlen
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1
          |""".stripMargin,
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100")
      assert(partialLimits(df).head.mode == PartialHash)
    }
  }

  test("Correctness: float/double -0.0 and NaN in PARTITION BY and ORDER BY") {
    withTempView("floats") {
      Seq(
        (-0.0d, 10, "neg_zero"),
        (0.0d, 20, "pos_zero"),
        (Double.NaN, 1, "nan_low"),
        (Double.NaN, 50, "nan_high"),
        (1.5d, 5, "one_half")
      ).toDF("k", "ts", "payload").coalesce(1).createOrReplaceTempView("floats")

      val df = checkMatchesSortBaseline(
        """
          |SELECT k, ts, payload FROM floats
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1
          |""".stripMargin,
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100")
      assert(partialLimits(df).head.mode == PartialHash)
    }
  }

  test("Correctness: non-binary-stable collated partition keys") {
    withTempView("collated") {
      sql(
        """
          |CREATE OR REPLACE TEMP VIEW collated AS
          |SELECT CAST(k AS STRING COLLATE UTF8_LCASE) AS k_ci,
          |       CAST(k AS STRING COLLATE UTF8_BINARY_RTRIM) AS k_rtrim,
          |       ts, payload
          |FROM VALUES
          |  ('abc', 10, 'lower_10'),
          |  ('ABC', 30, 'upper_30'),
          |  ('AbC', 20, 'mixed_20'),
          |  ('xyz', 5, 'x_5'),
          |  ('xyz   ', 25, 'x_pad_25') AS v(k, ts, payload)
          |""".stripMargin)

      Seq(
        """
          |SELECT k_ci, ts, payload FROM collated
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k_ci ORDER BY ts DESC) = 1
          |""".stripMargin,
        """
          |SELECT k_rtrim, ts, payload FROM collated
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k_rtrim ORDER BY ts DESC) = 1
          |""".stripMargin
      ).foreach { q =>
        val df = checkMatchesSortBaseline(q, SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100")
        assert(partialLimits(df).head.mode == PartialHash)
      }
    }
  }

  test("Streaming flush under small maxBytes and oversized single row") {
    withTempView("flush_t", "oversized_t") {
      val rows = (1 to 500).flatMap { k =>
        (1 to 10).map(ts => (k, ts, s"payload_${k}_${ts}_" + "a" * 32))
      }
      rows.toDF("k", "ts", "payload").coalesce(1).createOrReplaceTempView("flush_t")

      val df = checkMatchesSortBaseline(
        """
          |SELECT k, ts, payload FROM flush_t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1
          |""".stripMargin,
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MAX_BYTES.key -> "4k")
      val partial = partialLimits(df).head
      assert(partial.mode == PartialHash)
      assert(partial.metrics("numFlushes").value > 0L,
        "Expected multiple hash map flushes under 4k maxBytes")

      // Single row larger than maxBytes (128b) must pass through without looping or OOM.
      Seq(
        (1, 10, "x" * 2048),
        (1, 20, "y" * 2048),
        (2, 5, "z" * 2048)
      ).toDF("k", "ts", "payload").coalesce(1).createOrReplaceTempView("oversized_t")

      val oversizedDf = checkMatchesSortBaseline(
        """
          |SELECT k, ts, payload FROM oversized_t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1
          |""".stripMargin,
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MAX_BYTES.key -> "128b")
      val oversizedPartial = partialLimits(oversizedDf).head
      assert(oversizedPartial.mode == PartialHash)
      assert(oversizedPartial.metrics("numPassthroughRows").value == 3L)
    }
  }

  test("Adaptive bypass, multi-flush bypass, and early LIMIT termination") {
    withTempView("uniq_t", "thrash_t") {
      // 25,000 unique keys with 2MB cap: first batch crosses 10,000 rows and flushes once,
      // then switches to pass-through for remaining rows.
      spark.range(0, 25000, 1, 1)
        .select($"id".as("k"), ($"id" * 2).as("ts"), $"id".cast("string").as("payload"))
        .createOrReplaceTempView("uniq_t")

      // Pin the bypass thresholds the assertions below depend on, rather than relying on defaults.
      val df = checkMatchesSortBaseline(
        """
          |SELECT k, ts, payload FROM uniq_t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1
          |""".stripMargin,
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MAX_BYTES.key -> "2m",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_ROWS.key -> "10000",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_COMPACTION.key -> "1.05",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_COMPACTION_TO_SPILL.key -> "2.0")
      val partial = partialLimits(df).head
      assert(partial.mode == PartialHash)
      assert(partial.metrics("numFlushes").value == 1L,
        "Expected 1 flush followed by adaptive pass-through for all-unique keys")
      assert(partial.metrics("numPassthroughRows").value > 0L,
        "Expected remaining rows to be counted as pass-through rows")

      // Multi-flush bypass: working set exceeds tight maxBytes with weak per-batch compaction
      // stops thrashing after 2 flushes and switches to pass-through.
      spark.range(0, 40000, 1, 1)
        .select(
          (($"id" * 2654435761L) % 20000L).as("k"),
          $"id".as("ts"),
          repeat(lit("a"), 64).as("payload"))
        .createOrReplaceTempView("thrash_t")

      val thrashDf = checkMatchesSortBaseline(
        """
          |SELECT k, ts, payload FROM thrash_t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1
          |""".stripMargin,
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MAX_BYTES.key -> "1m",
        // Each 1m-budget epoch holds far fewer than 10000 rows before filling, so the
        // epoch-local bypass checks (see HashWindowGroupLimitEvaluatorFactory) need a smaller
        // minRows to ever engage within a single epoch instead of only across many flushes.
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_ROWS.key -> "1000",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_COMPACTION.key -> "1.05",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_COMPACTION_TO_SPILL.key -> "2.0")
      val thrashPartial = partialLimits(thrashDf).head
      assert(thrashPartial.mode == PartialHash)
      assert(thrashPartial.metrics("numFlushes").value <= 3L,
        s"Expected multi-flush bypass to stop thrashing, got " +
          s"${thrashPartial.metrics("numFlushes").value} flushes")
      assert(thrashPartial.metrics("numPassthroughRows").value > 0L)

      // Early LIMIT termination must cleanly release Tungsten memory via TaskCompletionListener.
      withSQLConf(
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_ENABLED.key -> "true") {
        val limited = sql(
          """
            |SELECT k, ts FROM uniq_t
            |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1
            |LIMIT 1
            |""".stripMargin)
        assert(limited.collect().length == 1)
      }
    }
  }

  test("Adaptive bypass: wide key space needs patience but unbounded keys still bypass promptly") {
    withTempView("wide_t", "unbounded_t") {
      // A key space 40x minRows: by the coupon collector effect, the windowed compaction ratio
      // only crosses minCompaction on the third periodic check here, not the first or second
      // (worked out from the exact exponential formula: with minRows = 5000 and 200000 keys, the
      // expected new-entries-per-window at checks 1/2/3 are ~4938/4817/4703, giving ratios of
      // ~1.013/1.038/1.063). Giving each ineffective window another chance exactly as long as it
      // keeps measurably improving on the last one (see HashTop1LimitIterator.lastWindowRatio)
      // lets this case reach its real, good compaction instead of bypassing before it gets there.
      // minRows is large enough here that the per-window entry counts are not noticeably noisy
      // from one real xxhash64 draw to another, so the three ratios above reliably show up in
      // that same increasing order.
      spark.range(0, 30000, 1, 1)
        .selectExpr("pmod(xxhash64(id), 200000) as k", "id as ts", "cast(id as string) as payload")
        .createOrReplaceTempView("wide_t")

      val wideDf = checkMatchesSortBaseline(
        """
          |SELECT k, ts, payload FROM wide_t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1
          |""".stripMargin,
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_ROWS.key -> "5000",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_COMPACTION.key -> "1.05",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_COMPACTION_TO_SPILL.key -> "2.0")
      val widePartial = partialLimits(wideDf).head
      assert(widePartial.mode == PartialHash)
      assert(widePartial.metrics("numPassthroughRows").value == 0L,
        "Expected the hash map to converge to real compaction rather than bypass")

      // Genuinely unbounded keys (every row distinct) must still bypass promptly: the windowed
      // ratio is exactly 1.0 every check and never improves, so patience runs out at the second
      // one, same as before this improving-window patience was added.
      spark.range(0, 12000, 1, 1)
        .select($"id".as("k"), $"id".as("ts"), $"id".cast("string").as("payload"))
        .createOrReplaceTempView("unbounded_t")

      val unboundedDf = checkMatchesSortBaseline(
        """
          |SELECT k, ts, payload FROM unbounded_t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1
          |""".stripMargin,
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_ROWS.key -> "5000",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_COMPACTION.key -> "1.05",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_COMPACTION_TO_SPILL.key -> "2.0")
      val unboundedPartial = partialLimits(unboundedDf).head
      assert(unboundedPartial.mode == PartialHash)
      assert(unboundedPartial.metrics("numPassthroughRows").value > 0L,
        "Expected prompt bypass for genuinely unbounded keys")
    }
  }

  test("Adaptive bypass: periodic re-probe recovers when key distribution turns favorable later") {
    withTempView("mixed_t") {
      // First 25000 rows: unique keys (bypass triggers quickly). Remaining 30000 rows:
      // low-cardinality scattered keys (1000 distinct) that a later re-probe should recognize and
      // resume real hashing for, recovering real compaction for the rest of the partition -- a
      // case a one-shot, never-reconsidered bypass (TungstenAggregationIterator's own design, and
      // this iterator's own before the re-probe was added) can never reach once bypassed.
      spark.range(0, 55000, 1, 1)
        .selectExpr(
          "case when id < 25000 then id else pmod(xxhash64(id), 1000) + 100000 end as k",
          "id as ts",
          "cast(id as string) as payload")
        .createOrReplaceTempView("mixed_t")

      val df = checkMatchesSortBaseline(
        """
          |SELECT k, ts, payload FROM mixed_t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1
          |""".stripMargin,
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_ROWS.key -> "100",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_COMPACTION.key -> "1.05",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_COMPACTION_TO_SPILL.key -> "2.0")
      val partial = partialLimits(df).head
      assert(partial.mode == PartialHash)
      // Without the re-probe, bypass triggered in the unique segment would never be
      // reconsidered, so nearly all of the low-cardinality segment's 30000 rows would also show
      // up as pass-through. A successful re-probe recovers real compaction for most of it instead.
      assert(partial.metrics("numPassthroughRows").value < 50000L,
        "Expected the re-probe to recover real compaction partway through the low-cardinality " +
          "segment, not leave the whole partition passed through")
      assert(partial.metrics("numFlushes").value >= 2L,
        "Expected at least one re-probe attempt beyond the original bypass-triggering flush")
    }
  }

  test("Pre-bucketed table keeps PartialHash; pre-sorted bucketed table removes partial") {
    withTable("bucketed_t", "bucketed_sorted_t") {
      val rows = (1 to 200).flatMap { k =>
        (1 to 20).map(ts => (k, ts, s"p_$ts"))
      }
      rows.toDF("k", "ts", "payload")
        .write
        .format("parquet")
        .bucketBy(4, "k")
        .mode("overwrite")
        .saveAsTable("bucketed_t")

      val df = checkMatchesSortBaseline(
        """
          |SELECT k, ts, payload FROM bucketed_t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1
          |""".stripMargin,
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1")
      val plan = df.queryExecution.executedPlan
      assert(collect(plan) { case s: ShuffleExchangeLike => s }.isEmpty,
        s"Expected 0 shuffles for bucketed table:\n$plan")
      val partials = partialLimits(df)
      assert(partials.size == 1 && partials.head.mode == PartialHash,
        s"Expected RemoveRedundantWindowGroupLimits to keep PartialHash:\n$plan")
      assert(collect(partials.head.child) { case s: SortExec => s }.isEmpty,
        s"Expected no SortExec below PartialHash:\n$plan")

      // Bucketed AND sorted by (k, ts) with ORDER BY ts ASC: child already satisfies ordering,
      // so ReplaceSortWithHashWindowGroupLimit keeps Partial, EnsureRequirements adds no sort,
      // and RemoveRedundantWindowGroupLimits removes the redundant partial node.
      rows.toDF("k", "ts", "payload")
        .coalesce(1)
        .write
        .format("parquet")
        .bucketBy(4, "k")
        .sortBy("k", "ts")
        .mode("overwrite")
        .saveAsTable("bucketed_sorted_t")

      val sortedDf = checkMatchesSortBaseline(
        """
          |SELECT k, ts, payload FROM bucketed_sorted_t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts ASC) = 1
          |""".stripMargin,
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.LEGACY_BUCKETED_TABLE_SCAN_OUTPUT_ORDERING.key -> "true")
      val sortedPlan = sortedDf.queryExecution.executedPlan
      assert(collect(sortedPlan) { case s: ShuffleExchangeLike => s }.isEmpty,
        s"Expected 0 shuffles:\n$sortedPlan")
      assert(collect(sortedPlan) { case s: SortExec => s }.isEmpty,
        s"Expected 0 SortExec when bucketed scan already satisfies ordering:\n$sortedPlan")
      assert(partialLimits(sortedDf).isEmpty,
        s"Expected redundant partial node to be removed:\n$sortedPlan")

      // Inner WindowExec gets its SortExec during EnsureRequirements; after EnsureRequirements,
      // RemoveRedundantWindowGroupLimits downgrades PartialHash -> Partial and removes both the
      // redundant partial limit and the upper sort.
      val stackedDf = checkMatchesSortBaseline(
        """
          |SELECT k, ts, s FROM (
          |  SELECT k, ts,
          |         SUM(ts) OVER (PARTITION BY k ORDER BY ts ASC, payload ASC
          |           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s
          |  FROM bucketed_t
          |) WHERE s > 0
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts ASC) = 1
          |""".stripMargin,
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1")
      val stackedPlan = stackedDf.queryExecution.executedPlan
      assert(partialLimits(stackedDf).isEmpty,
        s"Expected redundant partial node above ordered WindowExec to be removed:\n$stackedPlan")
      assert(collect(stackedPlan) { case s: SortExec => s }.length == 1,
        s"Expected only 1 SortExec (for inner WindowExec):\n$stackedPlan")
    }
  }

  test("PushDownLocalSort does not push sort below PartialHash WindowGroupLimitExec") {
    withTempView("t_push") {
      Seq((1, 10, 100), (1, 20, 50), (2, 5, 200), (2, 15, 10))
        .toDF("k", "ts", "v").repartition(2).createOrReplaceTempView("t_push")

      val query =
        """
          |SELECT k, ts, v FROM (
          |  SELECT k, ts, v FROM t_push
          |  QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1
          |)
          |SORT BY k, ts DESC, v ASC
          |""".stripMargin

      val df = checkMatchesSortBaseline(
        query,
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        SQLConf.PUSH_DOWN_LOCAL_SORT_ENABLED.key -> "true",
        SQLConf.PUSH_DOWN_LOCAL_SORT_THROUGH_CARDINALITY_REDUCER_ENABLED.key -> "true")
      val partials = partialLimits(df)
      assert(partials.size == 1 && partials.head.mode == PartialHash)
      assert(collect(partials.head.child) { case s: SortExec => s }.isEmpty)
    }
  }

  test("PushDownShuffleExchangeThroughUnion crosses PartialHash WindowGroupLimitExec") {
    withTempView("u1", "u2") {
      Seq((1, 10, "a"), (1, 20, "b"), (2, 5, "c")).toDF("k", "ts", "p")
        .repartition(4, $"k").createOrReplaceTempView("u1")
      Seq((1, 15, "d"), (2, 25, "e"), (3, 1, "f")).toDF("k", "ts", "p")
        .repartition(4, $"k").createOrReplaceTempView("u2")

      val query =
        """
          |SELECT k, ts, p FROM (
          |  SELECT k, ts, p FROM u1
          |  UNION ALL
          |  SELECT k, ts, p FROM u2
          |)
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1
          |""".stripMargin

      val df = checkMatchesSortBaseline(
        query,
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_ENABLED.key -> "true",
        SQLConf.PUSH_DOWN_SHUFFLE_THROUGH_UNION_LOOK_THROUGH_OPERATORS_ENABLED.key -> "true")
      assert(partialLimits(df).forall(_.mode == PartialHash))
    }
  }

  test("Off-heap Tungsten arena execution with zero memory leak and Kryo serialization") {
    // 1. Verify Kryo serialization of HashWindowGroupLimitEvaluatorFactory.
    val kAttr = AttributeReference("k", LongType)()
    val tsAttr = AttributeReference("ts", IntegerType)()
    val pAttr = AttributeReference("p", StringType)()
    val output = Seq(kAttr, tsAttr, pAttr)
    val factory = new HashWindowGroupLimitEvaluatorFactory(
      Seq(kAttr), Seq(SortOrder(tsAttr, Descending)), output, 64L * 1024L,
      10000L, 1.05, 2.0, null, null, null, null)
    val kryo = new KryoSerializer(new SparkConf()).newInstance()
    val roundTripped = kryo.deserialize[HashWindowGroupLimitEvaluatorFactory](
      kryo.serialize(factory))
    assert(roundTripped != null)

    // 2. Verify OFF_HEAP MemoryMode on both SingleLongTop1Map and GenericTop1Map with
    //    multi-batch flushing, variable-length row growth, NULL keys, and zero memory leak.
    Seq(Seq(kAttr), Seq(pAttr, kAttr)).foreach { partSpec =>
      val conf = new SparkConf()
        .set("spark.memory.offHeap.enabled", "true")
        .set("spark.memory.offHeap.size", "64m")
      val memMgr = new TestMemoryManager(conf)
      memMgr.limit(64L * 1024L * 1024L)
      val tmm = new TaskMemoryManager(memMgr, 0L)
      assert(tmm.getTungstenMemoryMode == MemoryMode.OFF_HEAP)

      val tc = new TaskContextImpl(0, 0, 0, 0L, 0, 0, tmm, new java.util.Properties(), null)
      val proj = UnsafeProjection.create(Array[DataType](LongType, IntegerType, StringType))
      val baseRows: Seq[(Any, Int, String)] = (1 to 100).flatMap { k =>
        Seq(
          (k.toLong, 10, "s"),
          (k.toLong, 30, "x" * 200),
          (k.toLong, 20, "mid"))
      } ++ Seq(
        (null, 5, "n1"),
        (null, 15, "n2_" + "z" * 100))
      // One pair of rows sharing the exact same (p, k) = ("dup", 50) tuple, differing only in
      // `ts`: positively exercises that GenericTop1Map merges rows within the same full
      // partition-key tuple while keeping rows that share only `k` (a different `p`) separate.
      // Both ts values stay below k = 50's existing winning ts = 30, so they do not affect the
      // k-only (SingleLongTop1Map) grouping checked below.
      val dupRows: Seq[(Any, Int, String)] = Seq((50L, 12, "dup"), (50L, 28, "dup"))
      val fixtureRows = baseRows ++ dupRows
      val inputRows: Seq[UnsafeRow] = fixtureRows.map { case (k, ts, p) =>
        proj(InternalRow(k, ts, UTF8String.fromString(p))).copy()
      }

      val iter = new HashTop1LimitIterator(
        inputRows.iterator,
        output,
        partSpec,
        Seq(SortOrder(tsAttr, Descending)),
        tc,
        maxBytes = 8L * 1024L,
        minRows = 10000L,
        minCompaction = 1.05,
        minCompactionToSpill = 2.0,
        numOutputRows = null,
        numFlushes = null,
        numPassthroughRows = null,
        peakMemory = null)

      val emitted = iter.map(_.copy()).toSeq
      tc.markTaskCompleted(None)
      assert(tmm.cleanUpAllAllocatedMemory() == 0L, "Expected zero leaked off-heap Tungsten memory")

      if (partSpec.length == 2) {
        // Every (p, k) tuple here is unique except the one deliberate ("dup", 50) pair, so
        // exactly one row must have been merged away. A key-building bug that keyed only on `k`
        // (ignoring `p`) would instead collapse every row sharing a `k` and drop far more than
        // this single row, which `byKey.size`/`exists` below cannot tell apart from correct
        // behavior since they also group by `k` alone.
        assert(emitted.length == fixtureRows.length - 1,
          s"Expected exactly 1 merged row (the (dup, 50) duplicate pair), got " +
            s"${fixtureRows.length - emitted.length} merged:\n$emitted")
        val dupWinner = emitted.filter(_.getUTF8String(2).toString == "dup")
        assert(dupWinner.length == 1 && dupWinner.head.getInt(1) == 28,
          s"Expected the (dup, 50) duplicate pair to merge to its higher-ts row (ts = 28):\n" +
            s"$dupWinner")
        // k = 50 also carries baseRows' 3 original (distinct-p) rows, so it keeps 4 rows total:
        // those 3 plus the single merged ("dup", 50) winner.
        val k50Rows = emitted.filter(r => !r.isNullAt(0) && r.getLong(0) == 50L)
        assert(k50Rows.length == 4,
          s"Expected k = 50 to keep 4 separate rows (3 original p's plus the merged dup pair), " +
            s"got ${k50Rows.length}:\n$k50Rows")
      }

      // Every non-null key must have emitted its true top-1 row (ts = 30), and NULL key ts = 15.
      val byKey = emitted.groupBy(r => if (r.isNullAt(0)) None else Some(r.getLong(0)))
      assert(byKey.size == 101)
      (1L to 100L).foreach { k =>
        assert(byKey(Some(k)).exists(_.getInt(1) == 30))
      }
      assert(byKey(None).exists(_.getInt(1) == 15))
    }
  }
}

class HashWindowGroupLimitSuite extends HashWindowGroupLimitSuiteBase
  with DisableAdaptiveExecutionSuite

class HashWindowGroupLimitSuiteAE extends HashWindowGroupLimitSuiteBase
  with EnableAdaptiveExecutionSuite
