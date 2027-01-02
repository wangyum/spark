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

import java.util.Properties

import org.apache.spark.{SparkConf, SparkException, TaskContext, TaskContextImpl}
import org.apache.spark.executor.TaskMetrics
import org.apache.spark.memory.{TaskMemoryManager, TestMemoryManager}
import org.apache.spark.metrics.MetricsSystem
import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.expressions.{Ascending, AttributeReference, BoundReference, Descending, GenericInternalRow, SortOrder, UnsafeProjection}
import org.apache.spark.sql.execution.{SortExec, SparkPlan, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.metric.SQLMetrics
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{IntegerType, LongType, StringType, StructField, StructType}
import org.apache.spark.unsafe.types.UTF8String

abstract class HashWindowGroupLimitSuiteBase
  extends QueryTest
  with SharedSparkSession
  with AdaptiveSparkPlanHelper {

  import testImplicits._

  protected val hashConf = SQLConf.WINDOW_GROUP_LIMIT_HASH_ENABLED.key
  protected val testMaxBytesKey = WindowGroupLimitExec.HASH_TEST_MAX_BYTES_KEY

  protected def collectLimits(plan: SparkPlan): Seq[WindowGroupLimitExec] =
    collect(plan) { case w: WindowGroupLimitExec => w }

  protected def collectSorts(plan: SparkPlan): Seq[SortExec] =
    collect(plan) { case s: SortExec => s }

  protected def checkHashMatchesBaseline(
      query: String,
      expectZeroSorts: Boolean = true,
      extraConfs: Seq[(String, String)] = Nil): DataFrame = {
    val expected = withSQLConf(((hashConf -> "false") +: extraConfs): _*) {
      sql(query).collect().toSeq
    }
    var resultDf: DataFrame = null
    withSQLConf(((hashConf -> "true") +: extraConfs): _*) {
      resultDf = sql(query)
      checkAnswer(resultDf, expected)
      val plan = resultDf.queryExecution.executedPlan
      val limits = collectLimits(plan)
      assert(limits.exists(_.mode == PartialHash), plan.toString)
      if (expectZeroSorts) {
        assert(limits.exists(_.mode == FinalHash), plan.toString)
        assert(collectSorts(plan).isEmpty, plan.toString)
      }
      if (!extraConfs.exists(_ == (SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"))) {
        val codegenLimits = collect(plan) {
          case w: WholeStageCodegenExec =>
            w.collect { case l: WindowGroupLimitExec if l.mode.isHash => l }
        }.flatten
        assert(codegenLimits.nonEmpty, plan.toString)
      }
    }
    resultDf
  }

  protected def createTestView(): Unit = {
    val rows = (0 until 2000).map { i =>
      val k = if (i % 17 == 0) null else (i % 23).toString
      val k2 = i % 3
      val ts = if (i % 11 == 0) null else Integer.valueOf((i * 7919) % 10007)
      val d = if (i % 13 == 0) Double.NaN
        else if (i % 29 == 0) -0.0
        else if (i % 31 == 0) Double.PositiveInfinity
        else if (i % 37 == 0) Double.NegativeInfinity
        else i.toDouble / 3
      val dec = BigDecimal(i) / 7
      val wideDec = BigDecimal("1234567890123456789") + BigDecimal(i)
      (k, k2, ts, d, s"payload-$i" * (1 + i % 5), dec, wideDec, (i, s"s$i"), i)
    }
    rows.toDF("k", "k2", "ts", "d", "s", "dec", "wdec", "st", "id")
      .repartition(4)
      .createOrReplaceTempView("t")
  }

  test("top-1 row_number uses PartialHash and FinalHash with zero sorts") {
    createTestView()
    Seq("ts DESC", "ts ASC", "ts DESC NULLS LAST", "ts DESC NULLS FIRST",
      "ts ASC NULLS FIRST", "ts ASC NULLS LAST").foreach { order =>
      Seq("true", "false").foreach { aqe =>
        checkHashMatchesBaseline(
          s"""SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY k ORDER BY $order, id) rn
             |FROM t) WHERE rn = 1""".stripMargin,
          extraConfs = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe))
      }
    }
  }

  test("multi-column keys, mixed order types, expressions and filter shapes") {
    createTestView()
    checkHashMatchesBaseline(
      """SELECT k, k2, s, dec, wdec, st FROM (SELECT *, row_number() OVER (
        |PARTITION BY k, k2 ORDER BY ts DESC NULLS LAST, id ASC) rn FROM t)
        |WHERE rn <= 1""".stripMargin)
    checkHashMatchesBaseline(
      """SELECT * FROM (SELECT *, row_number() OVER (
        |PARTITION BY k2 ORDER BY s DESC, id ASC) rn FROM t)
        |WHERE 2 > rn""".stripMargin)
    checkHashMatchesBaseline(
      """SELECT * FROM (SELECT *, row_number() OVER (
        |PARTITION BY k2 ORDER BY dec DESC, wdec ASC, id) rn FROM t)
        |WHERE rn < 2""".stripMargin)
    checkHashMatchesBaseline(
      """SELECT * FROM (SELECT *, row_number() OVER (
        |PARTITION BY k2 ORDER BY length(s) DESC, id + 1 ASC) rn FROM t)
        |WHERE rn = 1 AND k2 > 0""".stripMargin)
  }

  test("floating point partition and order keys including NaN, -0.0, +/-Infinity") {
    createTestView()
    checkHashMatchesBaseline(
      """SELECT * FROM (SELECT *, row_number() OVER (
        |PARTITION BY d ORDER BY id DESC) rn FROM t) WHERE rn = 1""".stripMargin)
    checkHashMatchesBaseline(
      """SELECT * FROM (SELECT *, row_number() OVER (
        |PARTITION BY k2 ORDER BY d DESC NULLS LAST, id) rn FROM t) WHERE rn = 1""".stripMargin)
    checkHashMatchesBaseline(
      """SELECT * FROM (SELECT *, row_number() OVER (
        |PARTITION BY k2 ORDER BY d ASC NULLS FIRST, id) rn FROM t) WHERE rn = 1""".stripMargin)
  }

  test("non-nullable variable-length order keys, structs and empty input") {
    checkHashMatchesBaseline(
      """SELECT * FROM (SELECT id % 50 AS k, cast(id AS string) AS s,
        |named_struct('a', id % 7, 'b', cast(id AS string)) AS st,
        |row_number() OVER (PARTITION BY id % 50 ORDER BY cast(id AS string) DESC) rn
        |FROM range(2000)) WHERE rn = 1""".stripMargin)
    checkHashMatchesBaseline(
      """SELECT * FROM (SELECT id % 50 AS k,
        |named_struct('a', id % 7, 'b', cast(id AS string)) AS st,
        |row_number() OVER (
        |  PARTITION BY id % 50
        |  ORDER BY named_struct('a', id % 7, 'b', cast(id AS string)) DESC, id) rn
        |FROM range(2000)) WHERE rn = 1""".stripMargin)
    // Empty runtime partitions (filter eliminates all rows after planning).
    checkHashMatchesBaseline(
      """SELECT * FROM (SELECT id % 10 AS k, id AS v,
        |row_number() OVER (PARTITION BY id % 10 ORDER BY id DESC) rn
        |FROM (SELECT /*+ REPARTITION(4) */ id FROM range(100) WHERE id < 0))
        |WHERE rn = 1""".stripMargin,
      extraConfs = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"))
  }

  test("non-UnsafeRow GenericInternalRow child input") {
    val schema = StructType(Seq(
      StructField("k", IntegerType, nullable = false),
      StructField("v", LongType, nullable = false),
      StructField("s", StringType, nullable = false)))
    val rdd = spark.sparkContext.parallelize(
      (0 until 1000).map(i => Row(i % 25, (i * 37L) % 997L, s"val-$i")), 4)
    spark.createDataFrame(rdd, schema).createOrReplaceTempView("generic_rdd_t")
    checkHashMatchesBaseline(
      """SELECT * FROM (SELECT *, row_number() OVER (
        |PARTITION BY k ORDER BY v DESC, s ASC) rn FROM generic_rdd_t) WHERE rn = 1""".stripMargin,
      extraConfs = Seq(
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"))
  }

  test("arena compaction reclaims dead rows on monotonic worst-case input without spilling") {
    // Rows arrive in ascending order of `v` while ordering `v DESC`, and each row's string payload
    // grows slightly so every incoming row replaces the previous winner and cannot fit in place.
    // Without arena compaction, dead bytes exhaust the tight cap and trigger sort fallback.
    val q =
      """SELECT k, v, length(s) FROM (
        |  SELECT k, v, s, row_number() OVER (PARTITION BY k ORDER BY v DESC) rn
        |  FROM (
        |    SELECT /*+ REPARTITION(2) */ id % 20 AS k, id AS v,
        |      repeat('x', 32 + cast(id / 20 AS int) * 8) AS s
        |    FROM range(3000)
        |  )
        |) WHERE rn = 1""".stripMargin
    val expected = withSQLConf(hashConf -> "false") { sql(q).collect().toSeq }
    withSQLConf(
        hashConf -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        testMaxBytesKey -> "256k") {
      val df = sql(q)
      checkAnswer(df, expected)
      val plan = df.queryExecution.executedPlan
      val limits = collectLimits(plan)
      assert(limits.exists(_.mode == PartialHash) && limits.exists(_.mode == FinalHash),
        plan.toString)
      assert(limits.forall(_.metrics("numTasksSpilled").value == 0L),
        s"Expected arena compaction to avoid spilling, got metrics: " +
          limits.map(l => s"${l.mode}: ${l.metrics("numTasksSpilled").value}").mkString(", "))
    }
  }

  test("spill and Grace-Hash / sort fallback for both PartialHash and FinalHash") {
    val q =
      """SELECT * FROM (
        |  SELECT id % 3000 AS k, (id * 7919) % 100003 AS v, repeat(cast(id AS string), 8) AS s,
        |    row_number() OVER (PARTITION BY id % 3000 ORDER BY (id * 7919) % 100003 DESC, id) rn
        |  FROM (SELECT /*+ REPARTITION(2) */ * FROM range(12000))
        |) WHERE rn = 1""".stripMargin
    val expected = withSQLConf(hashConf -> "false") { sql(q).collect().toSeq }
    withSQLConf(
        hashConf -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        testMaxBytesKey -> "192k") {
      val df = sql(q)
      checkAnswer(df, expected)
      val limits = collectLimits(df.queryExecution.executedPlan)
      val partial = limits.find(_.mode == PartialHash).get
      val finalOp = limits.find(_.mode == FinalHash).get
      assert(partial.metrics("numTasksSpilled").value > 0L)
      assert(finalOp.metrics("numTasksSpilled").value > 0L)
    }

    // Fixed-width schema spill exercises inline BytesToBytesMap + Grace-Hash spill.
    val fixedWidthSpillQuery =
      """SELECT k, v, w FROM (
        |  SELECT id % 4000 AS k, (id * 7919) % 100003 AS v, id AS w,
        |    row_number() OVER (PARTITION BY id % 4000 ORDER BY (id * 7919) % 100003 DESC, id) rn
        |  FROM (SELECT /*+ REPARTITION(2) */ * FROM range(16000))
        |) WHERE rn = 1""".stripMargin
    val fixedExpected = withSQLConf(hashConf -> "false") {
      sql(fixedWidthSpillQuery).collect().toSeq
    }
    withSQLConf(
        hashConf -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        testMaxBytesKey -> "192k") {
      val df = sql(fixedWidthSpillQuery)
      checkAnswer(df, fixedExpected)
      val limits = collectLimits(df.queryExecution.executedPlan)
      assert(limits.forall(_.metrics("numTasksSpilled").value > 0L))
    }

    // Single row larger than testMaxBytes and single-key skew jump directly to external sort.
    val bigRowQuery =
      """SELECT k, substr(s, 1, 5) FROM (
        |  SELECT id % 5 AS k, id AS v, repeat(cast(id % 10 AS string), 100000) AS s,
        |    row_number() OVER (PARTITION BY id % 5 ORDER BY id DESC) rn
        |  FROM range(20)
        |) WHERE rn = 1""".stripMargin
    val bigExpected = withSQLConf(hashConf -> "false") { sql(bigRowQuery).collect().toSeq }
    withSQLConf(
        hashConf -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        testMaxBytesKey -> "64k") {
      val df = sql(bigRowQuery)
      checkAnswer(df, bigExpected)
      val limits = collectLimits(df.queryExecution.executedPlan)
      assert(limits.forall(_.metrics("numTasksSpilled").value > 0L))
    }

    // Single-key skew with limit = 10 wide rows exceeding memory exercises zero-progress fallback.
    val skewKeyQuery =
      """SELECT k, v, length(s), rn FROM (
        |  SELECT 1L AS k, id AS v, repeat('a', 16000) AS s,
        |    row_number() OVER (PARTITION BY 1L ORDER BY id DESC) rn
        |  FROM range(30)
        |) WHERE rn <= 10""".stripMargin
    val skewExpected = withSQLConf(hashConf -> "false") { sql(skewKeyQuery).collect().toSeq }
    withSQLConf(
        hashConf -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1",
        testMaxBytesKey -> "64k") {
      val df = sql(skewKeyQuery)
      checkAnswer(df, skewExpected)
    }
  }
}

class HashWindowGroupLimitSuite extends HashWindowGroupLimitSuiteBase {
  import testImplicits._

  test("collated keys and kept WindowExec use PartialHash and sort-based Final") {
    val rows = (0 until 200).map { i =>
      val c = if (i % 2 == 0) s"key_${i % 15}" else s"KEY_${i % 15}"
      (c, i)
    }
    rows.toDF("c", "id").repartition(4).createOrReplaceTempView("coll_t")
    val q =
      """SELECT c, id FROM (
        |  SELECT c COLLATE UTF8_LCASE AS c, id,
        |    row_number() OVER (PARTITION BY c COLLATE UTF8_LCASE ORDER BY id DESC) rn
        |  FROM coll_t
        |) WHERE rn = 1""".stripMargin
    val expected = withSQLConf(hashConf -> "false") { sql(q).collect().toSeq }
    // Test both in-memory and forced spill for collated keys.
    Seq("", "96k").foreach { cap =>
      withSQLConf(
          hashConf -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          testMaxBytesKey -> cap) {
        val df = sql(q)
        checkAnswer(df, expected)
        val plan = df.queryExecution.executedPlan
        val limits = collectLimits(plan)
        assert(limits.exists(_.mode == PartialHash), plan.toString)
        // WindowExec stays above Final for non-binary-stable collated keys, so Final stays
        // sort-based to share the sort with WindowExec.
        assert(limits.exists(_.mode == Final), plan.toString)
        assert(!limits.exists(_.mode == FinalHash), plan.toString)
      }
    }

    // Multiple window expressions also keep WindowExec -> PartialHash + sort-based Final.
    createTestView()
    val multiWin =
      """SELECT * FROM (
        |  SELECT *, row_number() OVER (PARTITION BY k ORDER BY id DESC) rn,
        |    sum(id) OVER (PARTITION BY k ORDER BY id DESC
        |      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) sm
        |  FROM t
        |) WHERE rn = 1""".stripMargin
    val multiExpected = withSQLConf(hashConf -> "false") { sql(multiWin).collect().toSeq }
    withSQLConf(hashConf -> "true", SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val df = sql(multiWin)
      checkAnswer(df, multiExpected)
      val limits = collectLimits(df.queryExecution.executedPlan)
      assert(limits.exists(_.mode == PartialHash))
      assert(limits.exists(_.mode == Final))
    }
  }

  test("non-eligible shapes stay sort-based") {
    createTestView()
    withSQLConf(hashConf -> "true", SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      Seq(
        "SELECT * FROM (SELECT *, rank() OVER (PARTITION BY k ORDER BY id) rn FROM t) " +
          "WHERE rn = 1",
        "SELECT * FROM (SELECT *, dense_rank() OVER (PARTITION BY k ORDER BY id) rn FROM t) " +
          "WHERE rn <= 3",
        "SELECT * FROM (SELECT *, row_number() OVER (ORDER BY id) rn FROM t) WHERE rn = 1"
      ).foreach { q =>
        val limits = collectLimits(sql(q).queryExecution.executedPlan)
        assert(limits.forall(!_.mode.isHash), q)
      }
    }
  }

  test("top-K row_number (limit > 1) uses PartialHash with heap and Grace-Hash spill") {
    createTestView()
    Seq(2, 5, 15).foreach { k =>
      val q =
        s"""SELECT k, k2, ts, s, id, rn FROM (
           |  SELECT k, k2, ts, s, id,
           |    row_number() OVER (PARTITION BY k ORDER BY ts DESC NULLS LAST, id ASC) rn
           |  FROM t
           |) WHERE rn <= $k""".stripMargin
      checkHashMatchesBaseline(q, expectZeroSorts = false)
    }

    // Forced Grace-Hash spill for top-K (limit = 5) with variable-length payloads.
    val spillK =
      """SELECT k, v, s, rn FROM (
        |  SELECT id % 600 AS k, (id * 7919) % 100003 AS v, repeat(cast(id AS string), 6) AS s,
        |    row_number() OVER (PARTITION BY id % 600 ORDER BY (id * 7919) % 100003 DESC, id) rn
        |  FROM (SELECT /*+ REPARTITION(2) */ * FROM range(12000))
        |) WHERE rn <= 5""".stripMargin
    val expectedSpillK = withSQLConf(hashConf -> "false") { sql(spillK).collect().toSeq }
    withSQLConf(
        hashConf -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        testMaxBytesKey -> "192k") {
      val df = sql(spillK)
      checkAnswer(df, expectedSpillK)
      val partial = collectLimits(df.queryExecution.executedPlan).find(_.mode == PartialHash).get
      assert(partial.metrics("numTasksSpilled").value > 0L)
      assert(partial.metrics("spillSize").value > 0L)
    }
  }

  test("key-payload separation: empty payload and order key referencing partition key") {
    // Empty payload (all output columns come from partition key).
    checkHashMatchesBaseline(
      """SELECT k FROM (
        |  SELECT id % 30 AS k, row_number() OVER (PARTITION BY id % 30 ORDER BY id % 30) rn
        |  FROM range(1000)
        |) WHERE rn = 1""".stripMargin)

    // Order expression references both partition key and payload column.
    checkHashMatchesBaseline(
      """SELECT k, v FROM (
        |  SELECT id % 30 AS k, (id * 37) % 997 AS v,
        |    row_number() OVER (
        |      PARTITION BY id % 30 ORDER BY (id % 30) + ((id * 37) % 997) DESC, id) rn
        |  FROM range(1500)
        |) WHERE rn = 1""".stripMargin)

    // String partition key with fixed-length payload uses inline BytesToBytesMap without RowArena.
    checkHashMatchesBaseline(
      """SELECT k, v FROM (
        |  SELECT concat('u_', cast(id % 100 AS string)) AS k, (id * 7919) % 100003 AS v,
        |    row_number() OVER (
        |      PARTITION BY concat('u_', cast(id % 100 AS string))
        |      ORDER BY (id * 7919) % 100003 DESC, id) rn
        |  FROM range(4000)
        |) WHERE rn = 1""".stripMargin)
  }

  test("already-partitioned input collapses to single FinalHash; already-sorted stays streaming") {
    // 1. Already hash-partitioned on k, unsorted: RemoveRedundantWindowGroupLimits removes
    // PartialHash, leaving a single FinalHash with zero sorts and no extra shuffle.
    val prePart =
      """SELECT * FROM (
        |  SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v DESC) rn
        |  FROM (SELECT /*+ REPARTITION(4, k) */ id % 50 AS k, id AS v FROM range(2000))
        |) WHERE rn = 1""".stripMargin
    val prePartExpected = withSQLConf(hashConf -> "false") { sql(prePart).collect().toSeq }
    withSQLConf(hashConf -> "true", SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val df = sql(prePart)
      checkAnswer(df, prePartExpected)
      val plan = df.queryExecution.executedPlan
      val limits = collectLimits(plan)
      assert(limits.size == 1 && limits.head.mode == FinalHash, plan.toString)
      assert(collectSorts(plan).isEmpty, plan.toString)
    }

    // 2. Locally sorted on (k, v DESC), unpartitioned: Partial stays streaming Partial while
    // Final switches to FinalHash because EnsureRequirements inserts a shuffle before Final.
    val localSorted =
      """SELECT * FROM (
        |  SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v DESC) rn
        |  FROM (SELECT id % 50 AS k, id AS v FROM range(2000) SORT BY k ASC, v DESC)
        |) WHERE rn = 1""".stripMargin
    val localSortedExpected = withSQLConf(hashConf -> "false") { sql(localSorted).collect().toSeq }
    withSQLConf(hashConf -> "true", SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val df = sql(localSorted)
      assert(df.collect().sortBy(_.getLong(0)).toSeq ==
        localSortedExpected.sortBy(_.getLong(0)))
      val limits = collectLimits(df.queryExecution.executedPlan)
      assert(limits.exists(_.mode == Partial), df.queryExecution.executedPlan.toString)
      assert(limits.exists(_.mode == FinalHash), df.queryExecution.executedPlan.toString)
    }

    // 3. PushDownLocalSort must not push a downstream sort through FinalHash.
    val downstreamSort =
      """SELECT * FROM (
        |  SELECT id % 50 AS k, id AS v,
        |    row_number() OVER (PARTITION BY id % 50 ORDER BY id DESC) rn
        |  FROM range(2000)
        |) WHERE rn = 1 SORT BY k ASC, v DESC""".stripMargin
    val downstreamExpected = withSQLConf(hashConf -> "false") {
      sql(downstreamSort).collect().toSeq
    }
    withSQLConf(
        hashConf -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val df = sql(downstreamSort)
      assert(df.collect().sortBy(_.getLong(0)).toSeq ==
        downstreamExpected.sortBy(_.getLong(0)))
      // Verify output within each partition is actually sorted by (k ASC, v DESC).
      val partOrders = df.rdd.mapPartitions { it =>
        val pairs = it.map(r => (r.getLong(0), r.getLong(1))).toSeq
        Iterator(pairs == pairs.sortBy { case (k, v) => (k, -v) })
      }.collect()
      assert(partOrders.forall(identity))
    }
  }

  test("adaptive partial bypass fires accurately for K=1 and K>1 using surviving row ratio") {
    val minRows = SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_MIN_ROWS.key
    val uniqueQuery =
      """SELECT k, v FROM (
        |  SELECT id AS k, id * 3 AS v,
        |    row_number() OVER (PARTITION BY id ORDER BY id * 3 DESC) rn
        |  FROM (SELECT /*+ REPARTITION(4) */ * FROM range(20000))
        |) WHERE rn = 1""".stripMargin
    val lowCardQuery =
      """SELECT k, v FROM (
        |  SELECT id % 20 AS k, id * 3 AS v,
        |    row_number() OVER (PARTITION BY id % 20 ORDER BY id * 3 DESC) rn
        |  FROM (SELECT /*+ REPARTITION(4) */ * FROM range(20000))
        |) WHERE rn = 1""".stripMargin
    // limit = 50 with only 10 rows per group -> 0 rows eliminated (true compaction 1.0x), so
    // adaptive partial bypass MUST fire even though processedRows / numKeys = 10 >> 1.02.
    val topKNoReductionQuery =
      """SELECT k, v, rn FROM (
        |  SELECT id % 2000 AS k, id * 3 AS v,
        |    row_number() OVER (PARTITION BY id % 2000 ORDER BY id * 3 DESC) rn
        |  FROM (SELECT /*+ REPARTITION(2) */ * FROM range(20000))
        |) WHERE rn <= 50""".stripMargin

    withSQLConf(
        hashConf -> "true",
        minRows -> "1000",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key -> "false") {
      val df = sql(uniqueQuery)
      assert(df.collect().length == 20000)
      val partial = collectLimits(df.queryExecution.executedPlan).find(_.mode == PartialHash).get
      assert(partial.metrics("numPassthroughRows").value > 0L)

      val lowDf = sql(lowCardQuery)
      assert(lowDf.collect().length == 20)
      val lowPartial =
        collectLimits(lowDf.queryExecution.executedPlan).find(_.mode == PartialHash).get
      assert(lowPartial.metrics("numPassthroughRows").value == 0L)

      val topKDf = sql(topKNoReductionQuery)
      assert(topKDf.collect().length == 20000)
      val topKPartial =
        collectLimits(topKDf.queryExecution.executedPlan).find(_.mode == PartialHash).get
      assert(topKPartial.metrics("numPassthroughRows").value > 0L)
    }
  }

  test("exhausted TaskMemoryManager Grace-Hash spills cleanly for K=1, K=5, and K=50 heap") {
    val kAttr = AttributeReference("k", LongType, nullable = false)()
    val vAttr = AttributeReference("v", LongType, nullable = false)()
    val sAttr = AttributeReference("s", StringType, nullable = false)()
    val output = Seq(kAttr, vAttr, sAttr)
    val orderSpec = Seq(SortOrder(vAttr, Descending))
    val layout = new KeyPayloadLayout(Seq(kAttr), orderSpec, output)
    val numGroups = 10000
    val rowsPerGroup = 6
    val pad = "x" * 256
    val rowProj = UnsafeProjection.create(output, output)
    val inputRows = (0 until numGroups * rowsPerGroup).map { i =>
      val k = (i % numGroups).toLong
      val v = (i * 7919L) % 1000003L
      val r = new GenericInternalRow(Array[Any](k, v, UTF8String.fromString(s"$pad-$i")))
      rowProj.apply(r).copy()
    }

    Seq((1, false), (1, true), (5, false), (50, false)).foreach { case (limitK, isPartial) =>
      val expected = inputRows.groupBy(_.getLong(0)).map { case (k, rs) =>
        k -> rs.sortBy(r => -r.getLong(1)).take(limitK)
          .map(r => (r.getLong(0), r.getLong(1), r.getUTF8String(2).toString)).toSet
      }
      val memConf = new SparkConf(false)
        .set("spark.memory.offHeap.enabled", "false")
        .set("spark.buffer.pageSize", "256k")
      val mm = new TestMemoryManager(memConf)
      mm.limit(2L * 1024L * 1024L)
      val tmm = new TaskMemoryManager(mm, 0)
      val prevTc = TaskContext.get()
      val tc = new TaskContextImpl(
        stageId = 0, stageAttemptNumber = 0, partitionId = 0,
        taskAttemptId = 0, attemptNumber = 0, numPartitions = 1,
        taskMemoryManager = tmm,
        localProperties = new Properties,
        metricsSystem = null.asInstanceOf[MetricsSystem],
        taskMetrics = TaskMetrics.empty,
        cpuAmount = 1)
      TaskContext.setTaskContext(tc)
      try {
        val numOut = SQLMetrics.createMetric(sparkContext, "out")
        val peak = SQLMetrics.createSizeMetric(sparkContext, "peak")
        val spill = SQLMetrics.createSizeMetric(sparkContext, "spill")
        val spilledTasks = SQLMetrics.createMetric(sparkContext, "spilledTasks")
        val pass = SQLMetrics.createMetric(sparkContext, "pass")
        val cfg = HashTopNConfig(
          layout, limitK, isPartial = isPartial, minRows = 1000000L, testMaxBytes = Long.MaxValue)
        val iter = new HashTopNLimitIterator(
          inputRows.iterator, cfg, tc, numOut, peak, spill, spilledTasks, pass)
        val got = iter.map { r =>
          (r.getLong(0), r.getLong(1), r.getUTF8String(2).toString)
        }.toVector.groupBy(_._1).map { case (k, rs) => k -> rs.toSet }
        assert(got.size == numGroups)
        got.foreach { case (k, rs) =>
          assert(expected(k) == rs, s"Mismatch for k=$k limit=$limitK")
        }
        assert(spilledTasks.value == 1L)
        assert(spill.value > 0L)
        assert(tc.taskMetrics.memoryBytesSpilled > 0L)
        assert(tc.taskMetrics.diskBytesSpilled > 0L)
        assert(tmm.cleanUpAllAllocatedMemory() == 0L)
      } finally {
        if (prevTc != null) TaskContext.setTaskContext(prevTc) else TaskContext.unset()
      }
    }
  }
  test("WholeStageCodegen fuses with Project, Generate fan-out, Limit, and matches no-codegen") {
    val q =
      """SELECT k, v, payload FROM (
        |  SELECT k, v, concat('p-', cast(v AS string), '-', cast(k AS string)) AS payload,
        |    row_number() OVER (PARTITION BY k ORDER BY v DESC) rn
        |  FROM (
        |    SELECT id % 40 AS k, (id * 7919) % 100003 AS v
        |    FROM range(4000)
        |  )
        |) WHERE rn = 1""".stripMargin
    val expected = withSQLConf(hashConf -> "false") { sql(q).collect().toSeq }
    Seq(
      Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true"),
      Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"),
      Seq(SQLConf.CODEGEN_FACTORY_MODE.key -> "NO_CODEGEN")
    ).foreach { confs =>
      withSQLConf(((hashConf -> "true") +:
          (SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") +: confs): _*) {
        val df = sql(q)
        checkAnswer(df, expected)
      }
    }

    // Fan-out child (explode / GenerateExec) under adaptive bypass must not alias rows.
    val fanOut =
      """SELECT k, v FROM (
        |  SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v DESC) rn
        |  FROM (
        |    SELECT id * 10 + x AS k, x AS v
        |    FROM range(500)
        |    LATERAL VIEW explode(array(0, 1, 2, 3, 4, 5, 6, 7, 8, 9)) t AS x
        |  )
        |) WHERE rn = 1""".stripMargin
    val fanOutExpected = withSQLConf(hashConf -> "false") { sql(fanOut).collect().toSeq }
    withSQLConf(
        hashConf -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_MIN_ROWS.key -> "200") {
      val df = sql(fanOut)
      checkAnswer(df, fanOutExpected)
      val partial = collectLimits(df.queryExecution.executedPlan).find(_.mode == PartialHash).get
      assert(partial.metrics("numPassthroughRows").value > 0L)
    }

    // Limit above FinalHash exercises limitNotReachedCond and early cleanup.
    withSQLConf(hashConf -> "true", SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val limited = sql(s"$q LIMIT 5")
      assert(limited.collect().length == 5)
    }
  }
  test("streaming PartialGrouped / FinalGrouped on key-ordered inputs (K=1 and K=5)") {
    // 1. Range is both RangePartitioned and ordered by id -> collapses to single FinalGrouped
    // with ZERO SortExec and ZERO ShuffleExchangeExec!
    val rangeQ =
      """SELECT * FROM (
        |  SELECT id AS k, xxhash64(id) AS v,
        |    row_number() OVER (PARTITION BY id ORDER BY xxhash64(id) DESC) rn
        |  FROM range(0, 2000, 1, 4)
        |) WHERE rn = 1""".stripMargin
    val rangeExpected = withSQLConf(hashConf -> "false") { sql(rangeQ).collect().toSeq }
    Seq("true", "false").foreach { codegen =>
      withSQLConf(
          hashConf -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen) {
        val df = sql(rangeQ)
        checkAnswer(df, rangeExpected)
        val plan = df.queryExecution.executedPlan
        val limits = collectLimits(plan)
        assert(limits.size == 1 && limits.head.mode == FinalGrouped, plan.toString)
        assert(collectSorts(plan).isEmpty, plan.toString)
      }
    }

    // 2. Partitioned + sorted by k ONLY (not v) with multiple rows per key -> FinalGrouped K=1.
    val groupedK1 =
      """SELECT k, v, s FROM (
        |  SELECT k, v, s, row_number() OVER (PARTITION BY k ORDER BY v DESC, s ASC) rn
        |  FROM (
        |    SELECT /*+ REPARTITION(4, k) */ id % 50 AS k, (id * 7919) % 10007 AS v,
        |      concat('p-', cast(id AS string)) AS s
        |    FROM range(3000)
        |    SORT BY k ASC
        |  )
        |) WHERE rn = 1""".stripMargin
    val groupedK1Expected = withSQLConf(hashConf -> "false") { sql(groupedK1).collect().toSeq }
    Seq("true", "false").foreach { codegen =>
      withSQLConf(
          hashConf -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen) {
        val df = sql(groupedK1)
        assert(df.collect().sortBy(_.getLong(0)).toSeq ==
          groupedK1Expected.sortBy(_.getLong(0)))
        val limits = collectLimits(df.queryExecution.executedPlan)
        assert(limits.exists(_.mode == FinalGrouped), df.queryExecution.executedPlan.toString)
      }
    }

    // 3. Sorted locally by k ONLY with limit = 5 -> PartialGrouped (O(K) heap) + sort Final.
    val groupedK5 =
      """SELECT k, v, s, rn FROM (
        |  SELECT k, v, s, row_number() OVER (PARTITION BY k ORDER BY v DESC, s ASC) rn
        |  FROM (
        |    SELECT id % 40 AS k, (id * 7919) % 10007 AS v,
        |      concat('p-', cast(id AS string)) AS s
        |    FROM range(3000)
        |    SORT BY k ASC
        |  )
        |) WHERE rn <= 5""".stripMargin
    val groupedK5Expected = withSQLConf(hashConf -> "false") { sql(groupedK5).collect().toSeq }
    Seq("true", "false").foreach { codegen =>
      withSQLConf(
          hashConf -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen) {
        val df = sql(groupedK5)
        assert(df.collect().sortBy(r => (r.getLong(0), r.getInt(3))).toSeq ==
          groupedK5Expected.sortBy(r => (r.getLong(0), r.getInt(3))))
        val limits = collectLimits(df.queryExecution.executedPlan)
        assert(limits.exists(_.mode == PartialGrouped), df.queryExecution.executedPlan.toString)
      }
    }

    // 4. DESC and permuted key orderings use FinalGrouped + streaming LIMIT stops early.
    val descGrouped =
      """SELECT k, v, s FROM (
        |  SELECT k, v, s, row_number() OVER (PARTITION BY k ORDER BY v DESC, s ASC) rn
        |  FROM (
        |    SELECT /*+ REPARTITION(4, k) */ id % 50 AS k, (id * 7919) % 10007 AS v,
        |      concat('p-', cast(id AS string)) AS s
        |    FROM range(3000)
        |    SORT BY k DESC
        |  )
        |) WHERE rn = 1""".stripMargin
    val descExpected = withSQLConf(hashConf -> "false") { sql(descGrouped).collect().toSeq }
    withSQLConf(hashConf -> "true", SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val df = sql(descGrouped)
      assert(df.collect().sortBy(_.getLong(0)).toSeq == descExpected.sortBy(_.getLong(0)))
      val limits = collectLimits(df.queryExecution.executedPlan)
      assert(limits.size == 1 && limits.head.mode == FinalGrouped,
        df.queryExecution.executedPlan.toString)
    }

    val permutedGrouped =
      """SELECT k1, k2, v FROM (
        |  SELECT k1, k2, v, row_number() OVER (PARTITION BY k1, k2 ORDER BY v DESC) rn
        |  FROM (
        |    SELECT /*+ REPARTITION(4, k1, k2) */ id % 10 AS k1, (id div 10) % 10 AS k2,
        |      (id * 7919) % 10007 AS v
        |    FROM range(3000)
        |    SORT BY k2 DESC, k1 ASC
        |  )
        |) WHERE rn = 1""".stripMargin
    val permExpected = withSQLConf(hashConf -> "false") { sql(permutedGrouped).collect().toSeq }
    withSQLConf(hashConf -> "true", SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val df = sql(permutedGrouped)
      assert(df.collect().sortBy(r => (r.getLong(0), r.getLong(1))).toSeq ==
        permExpected.sortBy(r => (r.getLong(0), r.getLong(1))))
      val limits = collectLimits(df.queryExecution.executedPlan)
      assert(limits.size == 1 && limits.head.mode == FinalGrouped,
        df.queryExecution.executedPlan.toString)
    }

    // Streaming LIMIT above FinalGrouped stops reading early instead of scanning all rows.
    withSQLConf(hashConf -> "true", SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val limited = sql(
        """SELECT k, v FROM (
          |  SELECT id AS k, xxhash64(id) AS v,
          |    row_number() OVER (PARTITION BY id ORDER BY xxhash64(id) DESC) rn
          |  FROM range(0, 50000, 1, 1)
          |) WHERE rn = 1 LIMIT 5""".stripMargin)
      assert(limited.collect().length == 5)
      val grouped = collectLimits(limited.queryExecution.executedPlan).find(_.mode == FinalGrouped)
      assert(grouped.isDefined)
      assert(grouped.get.metrics("numOutputRows").value <= 5L)
    }
  }

  test("exact-prefix tie handling across nullable Long boundary values, Double, and Decimal") {
    val minLong = java.lang.Long.valueOf(Long.MinValue)
    val maxLong = java.lang.Long.valueOf(Long.MaxValue)
    val rows = Seq[(Int, java.lang.Long, java.lang.Double, BigDecimal, String)](
      (1, null, null, null, "null-1"),
      (1, minLong, Double.NegativeInfinity, BigDecimal("-99.99"), "a"),
      (1, minLong, Double.NegativeInfinity, BigDecimal("-99.99"), "b"),
      (1, maxLong, Double.PositiveInfinity, BigDecimal("99.99"), "c"),
      (1, maxLong, Double.NaN, BigDecimal("99.99"), "d"),
      (1, java.lang.Long.valueOf(0L), -0.0d, BigDecimal("0.00"), "e"),
      (1, java.lang.Long.valueOf(0L), 0.0d, BigDecimal("0.00"), "f"),
      (2, java.lang.Long.valueOf(42L), Double.NaN, BigDecimal("1.23"), "g"),
      (2, java.lang.Long.valueOf(42L), Double.NaN, BigDecimal("1.23"), "h"),
      (2, null, null, null, "null-2")
    )
    rows.toDF("k", "lv", "dv", "decv", "tag").repartition(2).createOrReplaceTempView("ties_t")

    Seq("lv ASC NULLS FIRST", "lv ASC NULLS LAST", "lv DESC NULLS FIRST", "lv DESC NULLS LAST",
      "dv ASC NULLS FIRST", "dv DESC NULLS LAST", "decv DESC NULLS LAST").foreach { ord =>
      Seq(1, 3).foreach { k =>
        // Compare projected order column (deterministic even across ties) for K=1 and K=3.
        val col = ord.split(" ").head
        val q =
          s"""SELECT k, $col FROM (
             |  SELECT k, $col, row_number() OVER (PARTITION BY k ORDER BY $ord) rn
             |  FROM ties_t
             |) WHERE rn <= $k""".stripMargin
        val expected = withSQLConf(hashConf -> "false") { sql(q).collect().toSeq }
        withSQLConf(hashConf -> "true", SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
          checkAnswer(sql(q), expected)
        }
      }
    }
  }

  test("AQE SMJ-to-SHJ conversion stays FinalHash while kept SMJ upgrades to FinalGrouped") {
    val left = spark.range(0, 2000, 1, 4).selectExpr("id % 200 AS k", "id AS lv")
    val right = spark.range(0, 2000, 1, 4).selectExpr("id % 200 AS k", "(id * 17) % 997 AS rv")
    left.createOrReplaceTempView("aqe_l")
    right.createOrReplaceTempView("aqe_r")

    // 1. Forced SortMergeJoin preserves k ASC -> upgrades to FinalGrouped with no extra sort.
    val smjQ =
      """SELECT k, lv, rv FROM (
        |  SELECT /*+ MERGE(r) */ l.k, l.lv, r.rv,
        |    row_number() OVER (PARTITION BY l.k ORDER BY r.rv DESC, l.lv DESC) rn
        |  FROM aqe_l l JOIN aqe_r r ON l.k = r.k
        |) WHERE rn = 1""".stripMargin
    val smjExpected = withSQLConf(hashConf -> "false") { sql(smjQ).collect().toSeq }
    withSQLConf(
        hashConf -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      val df = sql(smjQ)
      checkAnswer(df, smjExpected)
      val limits = collectLimits(df.queryExecution.executedPlan)
      assert(limits.exists(_.mode == FinalGrouped), df.queryExecution.executedPlan.toString)
    }

    // 2. AQE ConvertSortMergeJoinToShuffledHashJoin drops SMJ ordering -> stays FinalHash with
    // ZERO SortExecs inserted!
    val shjQ =
      """SELECT k, lv, rv FROM (
        |  SELECT l.k, l.lv, r.rv,
        |    row_number() OVER (PARTITION BY l.k ORDER BY r.rv DESC, l.lv DESC) rn
        |  FROM aqe_l l JOIN aqe_r r ON l.k = r.k
        |) WHERE rn = 1""".stripMargin
    withSQLConf(
        hashConf -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADAPTIVE_MAX_SHUFFLE_HASH_JOIN_LOCAL_MAP_THRESHOLD.key -> "64m",
        SQLConf.PREFER_SORTMERGEJOIN.key -> "false") {
      val df = sql(shjQ)
      checkAnswer(df, smjExpected)
      val plan = df.queryExecution.executedPlan
      val limits = collectLimits(plan)
      assert(limits.exists(_.mode == FinalHash), plan.toString)
      assert(collectSorts(plan).isEmpty, plan.toString)
    }
  }

  test("bypass hardening: minRows=0, post-spill wide-unique bypass, and reversible bypass") {
    val minRows = SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_MIN_ROWS.key

    // 1. minRows = 0 completely disables bypass even on unique keys with tight spill cap.
    val uniqueQ =
      """SELECT k, v FROM (
        |  SELECT id AS k, id * 3 AS v,
        |    row_number() OVER (PARTITION BY id ORDER BY id * 3 DESC) rn
        |  FROM (SELECT /*+ REPARTITION(2) */ * FROM range(6000))
        |) WHERE rn = 1""".stripMargin
    withSQLConf(
        hashConf -> "true",
        minRows -> "0",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        testMaxBytesKey -> "128k") {
      val df = sql(uniqueQ)
      assert(df.collect().length == 6000)
      val partial = collectLimits(df.queryExecution.executedPlan).find(_.mode == PartialHash).get
      assert(partial.metrics("numPassthroughRows").value == 0L)
      assert(partial.metrics("numTasksSpilled").value > 0L)
    }

    // 2. Wide unique keys spilling BEFORE reaching minRows still trigger bypass via post-spill
    // estimator instead of spilling all remaining rows to disk.
    val wideUniqueQ =
      """SELECT k, substr(s, 1, 5) FROM (
        |  SELECT id AS k, id AS v, repeat(cast(id % 10 AS string), 2048) AS s,
        |    row_number() OVER (PARTITION BY id ORDER BY id DESC) rn
        |  FROM (SELECT /*+ REPARTITION(2) */ * FROM range(4000))
        |) WHERE rn = 1""".stripMargin
    withSQLConf(
        hashConf -> "true",
        minRows -> "500",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        testMaxBytesKey -> "128k") {
      val df = sql(wideUniqueQ)
      assert(df.collect().length == 4000)
      val partial = collectLimits(df.queryExecution.executedPlan).find(_.mode == PartialHash).get
      assert(partial.metrics("numTasksSpilled").value > 0L)
      assert(partial.metrics("numPassthroughRows").value > 0L)
    }

    // 3. Wide repeating keys under tight memory NEVER trigger spill-time permanent bypass.
    val wideRepeatQ =
      """SELECT k, v, substr(s, 1, 5) FROM (
        |  SELECT id % 200 AS k, (id * 7919) % 100003 AS v,
        |    repeat(cast(id % 10 AS string), 1024) AS s,
        |    row_number() OVER (PARTITION BY id % 200 ORDER BY (id * 7919) % 100003 DESC, id) rn
        |  FROM (SELECT /*+ REPARTITION(2) */ * FROM range(6000))
        |) WHERE rn = 1""".stripMargin
    val wideRepeatExpected = withSQLConf(hashConf -> "false") { sql(wideRepeatQ).collect().toSeq }
    withSQLConf(
        hashConf -> "true",
        minRows -> "500",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        testMaxBytesKey -> "128k") {
      val df = sql(wideRepeatQ)
      checkAnswer(df, wideRepeatExpected)
      val partial = collectLimits(df.queryExecution.executedPlan).find(_.mode == PartialHash).get
      assert(partial.metrics("numTasksSpilled").value > 0L)
      assert(partial.metrics("numPassthroughRows").value == 0L)
    }

    // 4. Reversible bypass: unique prefix -> bypass -> 5 hot keys (verifies low-card hot-key
    // revocation via sampleRows) -> unique tail (verifies per-epoch mapStartRow re-bypass).
    val reversibleQ =
      """SELECT k, v FROM (
        |  SELECT CASE
        |    WHEN id < 3000 THEN id
        |    WHEN id < 15000 THEN id % 5
        |    ELSE id + 100000
        |  END AS k, id AS v,
        |    row_number() OVER (
        |      PARTITION BY CASE
        |        WHEN id < 3000 THEN id
        |        WHEN id < 15000 THEN id % 5
        |        ELSE id + 100000
        |      END
        |      ORDER BY id DESC) rn
        |  FROM (SELECT id FROM range(0, 24000, 1, 2))
        |) WHERE rn = 1""".stripMargin
    val revExpected = withSQLConf(hashConf -> "false") { sql(reversibleQ).collect().toSeq }
    Seq("true", "false").foreach { codegen =>
      withSQLConf(
          hashConf -> "true",
          minRows -> "500",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen) {
        val df = sql(reversibleQ)
        checkAnswer(df, revExpected)
        val partial = collectLimits(df.queryExecution.executedPlan).find(_.mode == PartialHash).get
        assert(partial.metrics("numPassthroughRows").value > 0L)
        // Must have revoked bypass during the 12,000 hot-key rows (reducing them to ~10 rows).
        assert(partial.metrics("numOutputRows").value < 16000L,
          s"Expected reversible bypass to reduce output, got ${partial.metrics("numOutputRows")}")
      }
    }
  }

  test("Hybrid-Hash spill resident hot-key updates, per-key eviction, and independent spill hash") {
    // 1. Skewed input with monotonically growing payload on hot keys exercises both in-place
    // resident updates and single-key eviction from the frozen map to spill (K=1 and K=3).
    Seq(1, 3).foreach { k =>
      val skewedQ =
        s"""SELECT k, v, length(s), rn FROM (
           |  SELECT CASE WHEN id % 5 = 0 THEN id % 10 ELSE 1000 + (id % 2000) END AS k,
           |    id AS v,
           |    repeat('x', 32 + cast((id % 500) / 2 AS int)) AS s,
           |    row_number() OVER (
           |      PARTITION BY CASE WHEN id % 5 = 0 THEN id % 10 ELSE 1000 + (id % 2000) END
           |      ORDER BY id DESC) rn
           |  FROM (SELECT /*+ REPARTITION(1) */ * FROM range(8000))
           |) WHERE rn <= $k""".stripMargin
      val expected = withSQLConf(hashConf -> "false") { sql(skewedQ).collect().toSeq }
      withSQLConf(
          hashConf -> "true",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          testMaxBytesKey -> "128k") {
        val df = sql(skewedQ)
        checkAnswer(df, expected)
      }
    }

    // 2. GracePartitionSpill partition hash at depth 0 must be independent of BytesToBytesMap's
    // seed (42) low 5 bits so keys in a single spill partition distribute across all map slots.
    val kAttr = AttributeReference("k", LongType, nullable = false)()
    val keyProj = UnsafeProjection.create(Seq(kAttr), Seq(kAttr))
    val spill = new GracePartitionSpill(32, depth = 0, keyOperations = null)
    try {
      val mapLowBitsInPart0 = scala.collection.mutable.BitSet()
      var i = 0L
      while (i < 8000L) {
        val kRow = keyProj.apply(new GenericInternalRow(Array[Any](i)))
        if (spill.partitionFor(kRow) == 0) {
          mapLowBitsInPart0 += (kRow.hashCode() & 31)
        }
        i += 1L
      }
      assert(mapLowBitsInPart0.size == 32,
        s"Expected all 32 BytesToBytesMap buckets to be hit, got ${mapLowBitsInPart0.size}")
    } finally {
      spill.abort()
    }
  }

  test("large limit falls back to sort-based; GroupedTopNDriver runtime order guard catches bugs") {
    // 1. limit > MAX_SUPPORTED_LIMIT (1000) stays sort-based instead of allocating huge arrays.
    withSQLConf(
        hashConf -> "true",
        SQLConf.WINDOW_GROUP_LIMIT_THRESHOLD.key -> "2000",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val q =
        """SELECT id, rn FROM (
          |  SELECT id, row_number() OVER (PARTITION BY id % 5 ORDER BY id DESC) rn
          |  FROM range(10000)
          |) WHERE rn <= 1500""".stripMargin
      val limits = collectLimits(sql(q).queryExecution.executedPlan)
      assert(limits.nonEmpty && limits.forall(l => !l.mode.isHash && !l.mode.isGrouped))
    }

    // 2. GroupedTopNDriver throws SparkException immediately when keys regress out of order.
    val kAttr = AttributeReference("k", LongType, nullable = false)()
    val vAttr = AttributeReference("v", LongType, nullable = false)()
    val out = Seq(kAttr, vAttr)
    val keyProj = UnsafeProjection.create(Seq(kAttr), out)
    val rowProj = UnsafeProjection.create(out, out)
    def mkRow(k: Long, v: Long): org.apache.spark.sql.catalyst.expressions.UnsafeRow =
      rowProj.apply(new GenericInternalRow(Array[Any](k, v))).copy()

    Seq(
      (Ascending, Seq((1L, 10L), (2L, 20L), (1L, 30L))),
      (Descending, Seq((5L, 10L), (3L, 20L), (4L, 30L)))
    ).foreach { case (dir, pairs) =>
      val keyOrd = Seq(SortOrder(BoundReference(0, LongType, nullable = false), dir))
      val cfg = GroupedTopNConfig(
        Seq(kAttr), Seq(SortOrder(vAttr, Descending)), out, limit = 1, keyOrder = keyOrd)
      val driver = cfg.createDriver()
      intercept[SparkException] {
        pairs.foreach { case (k, v) =>
          val r = mkRow(k, v)
          val kRow = keyProj.apply(r).copy()
          val action = driver.probe(kRow, v)
          if (action == GroupedTopNDriver.GROUPED_NEW_GROUP) {
            driver.startNewGroup(kRow, r, v)
          } else if (action != GroupedTopNDriver.GROUPED_REJECT) {
            driver.updateGroup(r, v, action == GroupedTopNDriver.GROUPED_FULL_CMP)
          }
        }
      }
    }
  }
}

class HashWindowGroupLimitOffHeapSuite extends HashWindowGroupLimitSuiteBase {
  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set("spark.memory.offHeap.enabled", "true")
      .set("spark.memory.offHeap.size", "128m")
  }
}
