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

import org.apache.spark.{SparkConf, TaskContext, TaskContextImpl}
import org.apache.spark.memory.{MemoryConsumer, MemoryMode, TaskMemoryManager, TestMemoryManager}
import org.apache.spark.serializer.KryoSerializer
import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Ascending, AttributeReference, Descending, Rand, RowNumber, SortOrder, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.execution.{
  LocalTableScanExec, ReplaceSortWithHashWindowGroupLimit, SortExec}
import org.apache.spark.sql.execution.adaptive.{
  AdaptiveSparkPlanHelper, DisableAdaptiveExecutionSuite, EnableAdaptiveExecutionSuite}
import org.apache.spark.sql.execution.exchange.ShuffleExchangeLike
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.functions.{lit, pmod, repeat, when, xxhash64}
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
        val partials = partialLimits(df)
        // The partial node of the empty table may be optimized away; the other queries have one.
        if (!q.contains("empty_t")) {
          assert(partials.nonEmpty, s"Expected a partial node:\n${df.queryExecution}")
        }
        assert(partials.forall(_.mode == PartialHash))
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
      val partial = partialLimits(df).head
      assert(partial.mode == PartialHash)
      // The final stage reduces whatever the partial node emits, so only the number of rows it
      // emits shows that its table took 0.0 and -0.0, and NaN and NaN, for one key each (the keys
      // are 0.0, NaN and 1.5). All the rows are in one partition, so one table sees them.
      assert(partial.metrics("numOutputRows").value == 3L)
    }
  }

  test("Correctness: non-binary-stable collated partition keys") {
    withTempView("collated") {
      sql(
        """
          |CREATE OR REPLACE TEMP VIEW collated AS
          |SELECT /*+ COALESCE(1) */ CAST(k AS STRING COLLATE UTF8_LCASE) AS k_ci,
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
      // As for the float keys, the number of rows the partial node emits shows how its table
      // compares the keys. Case-insensitively 'abc', 'ABC' and 'AbC' are one key, and 'xyz' and
      // 'xyz   ' two (3 keys); ignoring trailing spaces 'xyz' and 'xyz   ' are one key, and the
      // three cases of 'abc' three (4 keys).
      ).zip(Seq(3L, 4L)).foreach { case (q, expectedKeys) =>
        val df = checkMatchesSortBaseline(q, SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100")
        val partial = partialLimits(df).head
        assert(partial.mode == PartialHash)
        assert(partial.metrics("numOutputRows").value == expectedKeys)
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
        WindowGroupLimitExec.HASH_PARTIAL_TEST_MAX_BYTES_KEY -> "4k")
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
        WindowGroupLimitExec.HASH_PARTIAL_TEST_MAX_BYTES_KEY -> "128b")
      val oversizedPartial = partialLimits(oversizedDf).head
      assert(oversizedPartial.mode == PartialHash)
      assert(oversizedPartial.metrics("numPassthroughRows").value == 3L)
    }
  }

  test("Adaptive bypass, overflow into the sorter, and early LIMIT termination") {
    withTempView("uniq_t", "thrash_t") {
      // 50,000 unique keys: none of the first four 10,000-row windows shows any compaction (the
      // fourth does not improve on the first, three windows earlier), so hashing is bypassed at
      // row 40,000 and the remaining 10,000 rows are passed through.
      spark.range(0, 50000, 1, 1)
        .select($"id".as("k"), ($"id" * 2).as("ts"), $"id".cast("string").as("payload"))
        .createOrReplaceTempView("uniq_t")

      // Pin the bypass thresholds the assertions below depend on, rather than relying on defaults.
      val df = checkMatchesSortBaseline(
        """
          |SELECT k, ts, payload FROM uniq_t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1
          |""".stripMargin,
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_ROWS.key -> "10000",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_COMPACTION.key -> "1.05")
      val partial = partialLimits(df).head
      assert(partial.mode == PartialHash)
      assert(partial.metrics("numFlushes").value == 1L,
        "Expected 1 flush followed by adaptive pass-through for all-unique keys")
      assert(partial.metrics("numPassthroughRows").value == 10000L,
        "Expected the rows after the fourth ineffective window to be passed through")

      // Overflow: the working set (20,000 keys, each seen twice) exceeds a tight maxBytes, so
      // the hash table fills up. The first table collapses almost nothing (each of its keys is
      // seen once), so hashing stops paying and the rest of the input goes straight to the
      // sorter, which must still deduplicate keys that repeat across the table and the rest.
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
        WindowGroupLimitExec.HASH_PARTIAL_TEST_MAX_BYTES_KEY -> "1m",
        // Keep the periodic compaction check out of the way: this case is about overflow. (The
        // first 20,000 keys are all distinct, which that check would rightly bypass.)
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_ROWS.key -> "1000000",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_COMPACTION.key -> "1.05")
      val thrashPartial = partialLimits(thrashDf).head
      assert(thrashPartial.mode == PartialHash)
      assert(thrashPartial.metrics("numFlushes").value == 1L,
        "Expected one overflow, after which the rows go straight to the sorter")
      assert(thrashPartial.metrics("numPassthroughRows").value == 0L)
      // The sorter leaves exactly one row per distinct key (20,000 here). Emitting the full
      // table downstream as well would produce far more.
      assert(thrashPartial.metrics("numOutputRows").value == 20000L)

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

  test("A full table that collapsed little sends the rest of the input straight to the sorter") {
    withTempView("direct_t") {
      // 20,000 distinct keys, each seen twice in a scattered order. A 1m table holds roughly
      // 8,000 entries, so the first table fills up having collapsed almost nothing, and hashing
      // the other rows would only add work in front of the sorter that the rows reach anyway.
      spark.range(0, 40000, 1, 1)
        .select(
          (($"id" * 2654435761L) % 20000L).as("k"),
          $"id".as("ts"),
          repeat(lit("a"), 64).as("payload"))
        .createOrReplaceTempView("direct_t")
      val df = checkMatchesSortBaseline(
        """
          |SELECT k, ts, payload FROM direct_t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1
          |""".stripMargin,
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        WindowGroupLimitExec.HASH_PARTIAL_TEST_MAX_BYTES_KEY -> "1m",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_ROWS.key -> "1000000")
      val partial = partialLimits(df).head
      assert(partial.mode == PartialHash)
      assert(partial.metrics("numFlushes").value == 1L)
      assert(partial.metrics("numOutputRows").value == 20000L)
    }
  }

  test("Hashing continues across overflows while full tables collapse enough rows") {
    withTempView("hot_t") {
      // Three of four rows hit 100 hot keys, so every full table has collapsed several rows per
      // entry and is worth refilling. The sorter still has to deduplicate across tables.
      spark.range(0, 150000, 1, 1)
        .select(
          when(pmod($"id", lit(4L)) =!= 0L, pmod(xxhash64($"id"), lit(100L)))
            .otherwise(pmod(xxhash64($"id"), lit(20000L)) + 100L).as("k"),
          $"id".as("ts"),
          repeat(lit("a"), 64).as("payload"))
        .createOrReplaceTempView("hot_t")
      val df = checkMatchesSortBaseline(
        """
          |SELECT k, ts, payload FROM hot_t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1
          |""".stripMargin,
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        WindowGroupLimitExec.HASH_PARTIAL_TEST_MAX_BYTES_KEY -> "1m",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_ROWS.key -> "1000000")
      val partial = partialLimits(df).head
      assert(partial.mode == PartialHash)
      assert(partial.metrics("numFlushes").value >= 2L,
        "Expected the table to be refilled after an overflow that collapsed enough rows")
      val distinctKeys = spark.table("hot_t").select($"k").distinct().count()
      assert(partial.metrics("numOutputRows").value == distinctKeys)
    }
  }

  test("Bypass after overflow still reduces and emits the rows already moved to the sorter") {
    withTempView("overflow_then_unique_t") {
      // In the first 120,000 rows, three of four draw their keys from 100 hot values and the rest
      // from 12,000 others. A 1m table holds roughly 8,000 entries, so it fills up a few times
      // while compaction stays healthy (several rows per entry), and every full table moves to
      // the sorter. The next 30,000 rows are all distinct, so the periodic check bypasses hashing
      // while the sorter is already in use: its rows must still be reduced and emitted before the
      // pass-through.
      spark.range(0, 150000, 1, 1)
        .select(
          when($"id" < 120000L,
            when(pmod($"id", lit(4L)) =!= 0L, pmod(xxhash64($"id"), lit(100L)))
              .otherwise(pmod(xxhash64($"id"), lit(12000L)) + 100L))
            .otherwise($"id" + 1000000L).as("k"),
          $"id".as("ts"),
          repeat(lit("a"), 64).as("payload"))
        .createOrReplaceTempView("overflow_then_unique_t")

      val df = checkMatchesSortBaseline(
        """
          |SELECT k, ts, payload FROM overflow_then_unique_t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1
          |""".stripMargin,
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        WindowGroupLimitExec.HASH_PARTIAL_TEST_MAX_BYTES_KEY -> "1m",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_ROWS.key -> "1000",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_COMPACTION.key -> "1.05")
      val partial = partialLimits(df).head
      assert(partial.mode == PartialHash)
      // Only an overflow counts as a flush once the sorter exists, so two or more means the
      // bypass below happened with rows already in the sorter.
      assert(partial.metrics("numFlushes").value >= 2L,
        "Expected the table to overflow into the sorter at least twice before the bypass")
      assert(partial.metrics("numPassthroughRows").value > 0L,
        "Expected the all-distinct tail to be bypassed and passed through")
      // The sorter's rows were reduced across tables before the pass-through started, so the
      // partial emits exactly one row per distinct key.
      val distinctKeys = spark.table("overflow_then_unique_t").select($"k").distinct().count()
      assert(partial.metrics("numOutputRows").value == distinctKeys)
    }
  }

  test("Adaptive bypass: wide key space needs patience but unbounded keys still bypass promptly") {
    withTempView("wide_t", "unbounded_t") {
      // A key space 40x minRows: by the coupon collector effect, the windowed compaction ratio
      // only crosses minCompaction on the third periodic check here, not the first or second
      // (worked out from the exact exponential formula: with minRows = 5000 and 200000 keys, the
      // expected new-entries-per-window at checks 1/2/3 are ~4938/4817/4703, giving ratios of
      // ~1.013/1.038/1.063). Giving each ineffective window another chance exactly as long as its
      // ratio keeps rising over the last few (see HashTop1LimitIterator.recentRatios) lets this
      // case reach its real, good compaction instead of bypassing before it gets there.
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
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_COMPACTION.key -> "1.05")
      val widePartial = partialLimits(wideDf).head
      assert(widePartial.mode == PartialHash)
      assert(widePartial.metrics("numPassthroughRows").value == 0L,
        "Expected the hash map to converge to real compaction rather than bypass")

      // Genuinely unbounded keys (every row distinct) must still bypass promptly: the windowed
      // ratio is exactly 1.0 every check and never rises, so patience runs out at the fourth one,
      // the first that has a window three windows earlier to compare with (20,000 rows here).
      spark.range(0, 30000, 1, 1)
        .select($"id".as("k"), $"id".as("ts"), $"id".cast("string").as("payload"))
        .createOrReplaceTempView("unbounded_t")

      val unboundedDf = checkMatchesSortBaseline(
        """
          |SELECT k, ts, payload FROM unbounded_t
          |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) = 1
          |""".stripMargin,
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_ROWS.key -> "5000",
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_COMPACTION.key -> "1.05")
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
        SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_MIN_COMPACTION.key -> "1.05")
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
      val partials = partialLimits(df)
      assert(partials.nonEmpty && partials.forall(_.mode == PartialHash),
        s"Expected PartialHash nodes:\n${df.queryExecution.executedPlan}")
    }
  }

  test("Rows are emitted downstream when the sorter cannot get memory") {
    val kAttr = AttributeReference("k", LongType)()
    val tsAttr = AttributeReference("ts", IntegerType)()
    val pAttr = AttributeReference("p", StringType)()
    val output = Seq(kAttr, tsAttr, pAttr)
    // The table is only limited by this task's memory, so it takes all of it and leaves nothing
    // for the sorter that a full table moves its rows to.
    val memMgr = new TestMemoryManager(new SparkConf())
    memMgr.limit(256L * 1024L)
    val tmm = new TaskMemoryManager(memMgr, 0L)
    val tc = new TaskContextImpl(0, 0, 0, 0L, 0, 0, tmm, new java.util.Properties(), null)
    val proj = UnsafeProjection.create(Array[DataType](LongType, IntegerType, StringType))
    val numKeys = 3000
    val inputRows: Seq[UnsafeRow] = (for {
      rep <- 1 to 3
      k <- 1 to numKeys
    } yield proj(InternalRow(k.toLong, rep * 10 + (k % 7), UTF8String.fromString("x" * 40))).copy())

    val numFlushes = new SQLMetric("sum")
    val iter = new HashTop1LimitIterator(
      inputRows.iterator,
      output,
      Seq(kAttr),
      Seq(SortOrder(tsAttr, Descending)),
      tc,
      maxBytes = Long.MaxValue,
      minRows = 1000000L,
      minCompaction = 1.05,
      numOutputRows = null,
      numFlushes = numFlushes,
      numPassthroughRows = null,
      peakMemory = null)

    TaskContext.setTaskContext(tc)
    val emitted = try iter.map(_.copy()).toSeq finally TaskContext.unset()
    tc.markTaskCompleted(None)
    assert(tmm.cleanUpAllAllocatedMemory() == 0L, "Expected no leaked memory")
    assert(numFlushes.value > 0L, "Expected the table to fill up")
    // The rows left in a full table were emitted instead of being moved to the sorter, so keys
    // can repeat; reducing them again must still give each key's best row (ts = 30 + k % 7).
    assert(emitted.length > numKeys,
      s"Expected rows emitted downstream, not reduced by the sorter, got ${emitted.length}")
    val best = emitted.groupBy(_.getLong(0)).map {
      case (k, rows) => k -> rows.map(_.getInt(1)).max
    }
    assert(best.size == numKeys)
    (1 to numKeys).foreach { k => assert(best(k.toLong) == 30 + (k % 7), s"key $k") }
  }

  test("A reserve keeps the sorter alive when the table takes the rest of the task's memory") {
    val kAttr = AttributeReference("k", LongType)()
    val tsAttr = AttributeReference("ts", IntegerType)()
    val pAttr = AttributeReference("p", StringType)()
    val output = Seq(kAttr, tsAttr, pAttr)
    // The table is only limited by this task's memory (12MB, 64k pages). Without the reserve it
    // would take all of it and the sorter could not get its first page.
    val memMgr = new TestMemoryManager(new SparkConf().set("spark.buffer.pageSize", "64k"))
    memMgr.limit(12L * 1024L * 1024L)
    val tmm = new TaskMemoryManager(memMgr, 0L)
    val tc = new TaskContextImpl(0, 0, 0, 0L, 0, 0, tmm, new java.util.Properties(), null)
    val proj = UnsafeProjection.create(Array[DataType](LongType, IntegerType, StringType))
    val numKeys = 100000
    // Each key's three rows are adjacent, so a full table has collapsed three rows per entry and
    // hashing goes on, each full table moving to the sorter.
    val inputRows: Seq[UnsafeRow] = (for {
      k <- 1 to numKeys
      rep <- 1 to 3
    } yield proj(InternalRow(k.toLong, rep * 10 + (k % 7), UTF8String.fromString("x" * 40))).copy())

    val numFlushes = new SQLMetric("sum")
    val iter = new HashTop1LimitIterator(
      inputRows.iterator,
      output,
      Seq(kAttr),
      Seq(SortOrder(tsAttr, Descending)),
      tc,
      maxBytes = Long.MaxValue,
      minRows = 1000000L,
      minCompaction = 1.05,
      numOutputRows = null,
      numFlushes = numFlushes,
      numPassthroughRows = null,
      peakMemory = null)

    TaskContext.setTaskContext(tc)
    val emitted = try iter.map(_.copy()).toSeq finally TaskContext.unset()
    tc.markTaskCompleted(None)
    assert(tmm.cleanUpAllAllocatedMemory() == 0L, "Expected no leaked memory")
    assert(numFlushes.value > 0L, "Expected the table to fill up")
    // Every full table went to the sorter, which reduced the keys that repeat across tables.
    assert(emitted.length == numKeys, s"Expected one row per key, got ${emitted.length}")
    assert(emitted.forall(r => r.getInt(1) == 30 + (r.getLong(0) % 7).toInt))
  }

  test("Direct mode passes the rest of the input through when the sorter cannot grow") {
    val kAttr = AttributeReference("k", LongType)()
    val tsAttr = AttributeReference("ts", IntegerType)()
    val pAttr = AttributeReference("p", StringType)()
    val output = Seq(kAttr, tsAttr, pAttr)
    // Little memory for the task as a whole: the first table fills up having collapsed nothing
    // (every key of the first pass is new), so the rest of the input goes straight to the sorter,
    // which cannot hold it and cannot spill enough in this task.
    val memMgr = new TestMemoryManager(new SparkConf().set("spark.buffer.pageSize", "64k"))
    memMgr.limit(12L * 1024L * 1024L)
    val tmm = new TaskMemoryManager(memMgr, 0L)
    val tc = new TaskContextImpl(0, 0, 0, 0L, 0, 0, tmm, new java.util.Properties(), null)
    val proj = UnsafeProjection.create(Array[DataType](LongType, IntegerType, StringType))
    val numKeys = 100000
    val inputRows: Seq[UnsafeRow] = (for {
      rep <- 1 to 2
      k <- 1 to numKeys
    } yield proj(InternalRow(k.toLong, rep * 10 + (k % 7), UTF8String.fromString("x" * 40))).copy())

    val iter = new HashTop1LimitIterator(
      inputRows.iterator,
      output,
      Seq(kAttr),
      Seq(SortOrder(tsAttr, Descending)),
      tc,
      maxBytes = Long.MaxValue,
      minRows = 1000000L,
      minCompaction = 1.05,
      numOutputRows = null,
      numFlushes = null,
      numPassthroughRows = null,
      peakMemory = null)

    TaskContext.setTaskContext(tc)
    val emitted = try iter.map(_.copy()).toSeq finally TaskContext.unset()
    tc.markTaskCompleted(None)
    assert(tmm.cleanUpAllAllocatedMemory() == 0L, "Expected no leaked memory")
    // Keys may repeat, since what was passed through was not reduced, but the best row of every
    // key must be among the emitted rows (ts = 20 + k % 7).
    val best = emitted.groupBy(_.getLong(0)).map {
      case (k, rows) => k -> rows.map(_.getInt(1)).max
    }
    assert(best.size == numKeys)
    (1 to numKeys).foreach { k => assert(best(k.toLong) == 20 + (k % 7), s"key $k") }
  }

  test("The consumer of the emitted rows can get a page while the table holds its memory") {
    val kAttr = AttributeReference("k", LongType)()
    val tsAttr = AttributeReference("ts", IntegerType)()
    val pAttr = AttributeReference("p", StringType)()
    val output = Seq(kAttr, tsAttr, pAttr)
    val reserveBytes = 5L * 1024L * 1024L
    // Room for the reserve and a small table only.
    val memMgr = new TestMemoryManager(new SparkConf().set("spark.buffer.pageSize", "64k"))
    memMgr.limit(reserveBytes + 256L * 1024L)
    val tmm = new TaskMemoryManager(memMgr, 0L)
    val tc = new TaskContextImpl(0, 0, 0, 0L, 0, 0, tmm, new java.util.Properties(), null)
    val proj = UnsafeProjection.create(Array[DataType](LongType, IntegerType, StringType))
    val inputRows: Seq[UnsafeRow] = (1 to 50).map { k =>
      proj(InternalRow(k.toLong, k, UTF8String.fromString("x" * 40))).copy()
    }
    val iter = new HashTop1LimitIterator(
      inputRows.iterator,
      output,
      Seq(kAttr),
      Seq(SortOrder(tsAttr, Descending)),
      tc,
      maxBytes = Long.MaxValue,
      // The 50 keys are all distinct, so hashing is bypassed after two windows of 10 rows and the
      // table is emitted as it is, holding its memory, while the rest of the input passes through.
      minRows = 10L,
      minCompaction = 1.05,
      numOutputRows = null,
      numFlushes = null,
      numPassthroughRows = null,
      peakMemory = null)

    // Stands for the shuffle writer, which needs a page for the first row it receives.
    val downstream = new MemoryConsumer(tmm, 64L * 1024L, MemoryMode.ON_HEAP) {
      override def spill(size: Long, trigger: MemoryConsumer): Long = 0L
    }
    val blocker = new MemoryConsumer(tmm, 64L * 1024L, MemoryMode.ON_HEAP) {
      override def spill(size: Long, trigger: MemoryConsumer): Long = 0L
    }

    TaskContext.setTaskContext(tc)
    try {
      // The table is built and holds its memory once the first row is ready.
      assert(iter.hasNext)
      // Everything the table left unused is taken by others, as in a task whose share is used up.
      var blockerPage = tmm.allocatePage(64L * 1024L, blocker)
      while (blockerPage != null) {
        blockerPage = tmm.allocatePage(64L * 1024L, blocker)
      }
      iter.next()
      val page = tmm.allocatePage(64L * 1024L, downstream)
      assert(page != null && page.size() >= 64L * 1024L)
      tmm.freePage(page, downstream)
      while (iter.hasNext) {
        iter.next()
      }
    } finally {
      TaskContext.unset()
    }
    tc.markTaskCompleted(None)
    tmm.cleanUpAllAllocatedMemory()
  }

  test("Correctness: partition key types and widths") {
    withTempView("typed_t") {
      spark.range(0, 2000, 1, 4).selectExpr(
        "id AS ts",
        "CAST(id % 5 AS DECIMAL(10, 2)) AS d",
        "CAST(id % 3 AS BOOLEAN) AS b",
        "CAST(id % 11 AS TIMESTAMP) AS t",
        "date_add(DATE'2020-01-01', CAST(id % 4 AS INT)) AS dt",
        "named_struct('a', CAST(id % 3 AS INT), 'b', CAST(id % 2 AS STRING)) AS s",
        "array(CAST(id % 3 AS INT), CAST(id % 2 AS INT)) AS a",
        "CAST(id % 3 AS INT) AS k1",
        "CAST(id % 5 AS STRING) AS k2",
        "id % 7 AS k3",
        "CAST(id AS STRING) AS payload").createOrReplaceTempView("typed_t")
      Seq("d", "b", "t", "dt", "s", "a", "k1, k2, k3").foreach { key =>
        val df = checkMatchesSortBaseline(
          s"""
             |SELECT $key, ts, payload FROM typed_t
             |QUALIFY ROW_NUMBER() OVER (PARTITION BY $key ORDER BY ts DESC) = 1
             |""".stripMargin,
          SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100")
        val partials = partialLimits(df)
        assert(partials.nonEmpty && partials.forall(_.mode == PartialHash),
          s"Expected PartialHash for the key ($key):\n${df.queryExecution.executedPlan}")
      }
    }
  }

  test("Shapes the hash mode does not take keep the sort-based partial node") {
    withTempView("shape_t") {
      spark.range(0, 100, 1, 4).selectExpr("id % 7 AS k", "id AS ts")
        .createOrReplaceTempView("shape_t")
      Seq(
        "SELECT k, ts FROM shape_t " +
          "QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) <= 2",
        "SELECT k, ts FROM shape_t " +
          "QUALIFY RANK() OVER (PARTITION BY k ORDER BY ts DESC) = 1"
      ).foreach { q =>
        val df = checkMatchesSortBaseline(q, SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "100")
        val partials = partialLimits(df)
        assert(partials.nonEmpty && partials.forall(_.mode == Partial),
          s"Expected the sort-based Partial for:\n$q\n${df.queryExecution.executedPlan}")
      }
    }
  }

  test("Adaptive bypass is not triggered by the noise in the ratios of a wide key space") {
    val kAttr = AttributeReference("k", LongType)()
    val tsAttr = AttributeReference("ts", IntegerType)()
    val output = Seq(kAttr, tsAttr)
    val proj = UnsafeProjection.create(Array[DataType](LongType, IntegerType))
    // 2M possible keys, so the first windows of 10,000 rows hardly repeat a key and the ratio of
    // a window rises by only about 0.005 from one window to the next, which the random number of
    // new keys in a window can undo: it must not read as keys that never repeat.
    (1 to 20).foreach { seed =>
      val rnd = new java.util.Random(seed)
      val rows = Seq.fill(250000) {
        proj(InternalRow(rnd.nextInt(2000000).toLong, rnd.nextInt(1000))).copy()
      }
      val memMgr = new TestMemoryManager(new SparkConf())
      val tmm = new TaskMemoryManager(memMgr, 0L)
      val tc = new TaskContextImpl(0, 0, 0, 0L, 0, 0, tmm, new java.util.Properties(), null)
      val passthrough = new SQLMetric("sum")
      val iter = new HashTop1LimitIterator(
        rows.iterator,
        output,
        Seq(kAttr),
        Seq(SortOrder(tsAttr, Descending)),
        tc,
        maxBytes = Long.MaxValue,
        minRows = 10000L,
        minCompaction = 1.05,
        numOutputRows = null,
        numFlushes = null,
        numPassthroughRows = passthrough,
        peakMemory = null)
      TaskContext.setTaskContext(tc)
      try iter.foreach(_ => ()) finally TaskContext.unset()
      tc.markTaskCompleted(None)
      assert(tmm.cleanUpAllAllocatedMemory() == 0L, "Expected no leaked memory")
      assert(passthrough.value == 0L, s"Hashing was bypassed with seed $seed")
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
      10000L, 1.05, null, null, null, null)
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
        numOutputRows = null,
        numFlushes = null,
        numPassthroughRows = null,
        peakMemory = null)

      // The sorter that receives the rows of a full table reads the current TaskContext.
      TaskContext.setTaskContext(tc)
      val emitted = try iter.map(_.copy()).toSeq finally TaskContext.unset()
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
