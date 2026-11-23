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

package org.apache.spark.sql.execution.benchmark

import org.apache.spark.benchmark.Benchmark
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.window.WindowGroupLimitExec
import org.apache.spark.sql.internal.SQLConf

/**
 * Benchmark for `spark.sql.windowExec.groupLimit.hashPushdown.enabled` (SPARK-61804),
 * isolating the two structurally distinct shapes TPC-DS q44 / q70 / q70a exercise:
 *
 *   - "empty partitionSpec" (q44's shape): `RANK() OVER (ORDER BY ...)`, no `PARTITION BY`.
 *     The planner inserts Partial WindowGroupLimit -> Exchange(SinglePartition) ->
 *     Final WindowGroupLimit, since a global rank needs every row funneled through one
 *     final pass regardless of how many upstream partitions fed it.
 *   - "non-empty partitionSpec, Final-only" (q70/q70a's shape): `RANK() OVER (PARTITION BY
 *     k ORDER BY ...)` where the upstream shuffle already hash-partitions by `k`, so only
 *     a Final WindowGroupLimit is planted (no Partial stage, no extra Exchange).
 *
 * A production run (SPARK-61804's own follow-up investigation) measured q44 getting
 * *slower* under the hash path (0.48x) while q70 got faster (1.41x) and q70a was flat
 * (0.93x) -- this benchmark isolates just the WindowGroupLimit subtree (no joins, no
 * table scans) at varying row/partition counts to find out whether that q44 regression
 * reproduces outside the full TPC-DS query, and if so, at what shape.
 *
 * To run this benchmark:
 * {{{
 *   1. without sbt: bin/spark-submit --class <this class>
 *      --jars <spark core test jar>,<spark catalyst test jar> <spark sql test jar>
 *   2. build/sbt "sql/Test/runMain
 *      org.apache.spark.sql.execution.benchmark.WindowGroupLimitBenchmark"
 *   3. generate result: SPARK_GENERATE_BENCHMARK_FILES=1 build/sbt
 *      "sql/Test/runMain org.apache.spark.sql.execution.benchmark.WindowGroupLimitBenchmark"
 *      Results will be written to "benchmarks/WindowGroupLimitBenchmark-results.txt".
 * }}}
 */
object WindowGroupLimitBenchmark extends SqlBasedBenchmark with AdaptiveSparkPlanHelper {

  // Section A: empty-partitionSpec (q44-shape) row-count sweep, fixed shuffle partitions.
  private val A_ROWS = Seq(5000L, 20000L, 100000L)
  private val A_SHUFFLE_PARTITIONS = 200

  // Section B: empty-partitionSpec (q44-shape) shuffle-partition-count sweep, fixed rows --
  // isolates whether AQE coalescing the Partial stage down to few/one partitions is the
  // deciding factor (the hypothesis this benchmark was written to test).
  private val B_ROWS = 20000L
  private val B_SHUFFLE_PARTITIONS = Seq(1, 4, 50, 200)

  // Section C: non-empty partitionSpec (q70/q70a-shape) -- same total row count as Section A's
  // middle point, spread across many partition keys instead of one, Final-only (no Partial).
  private val C_ROWS = 20000L
  private val C_NUM_KEYS = 50

  // Section D: heavy-tie-at-winning-value sweep (q44 data-skew hypothesis), fixed row count.
  private val D_ROWS = 20000L
  private val D_TIED_FRACTIONS = Seq(0.0, 0.3, 0.6, 0.9, 0.99)

  private val LIMIT = 10
  private val ITERS = 5

  override def getSparkSession: SparkSession = {
    // local[4]: unlike the trait default (local[1]), this needs real task parallelism for the
    // Partial stage's multiple shuffle-reader tasks to be meaningfully exercised. The actual
    // shuffle-partition count used by each case is set per-section via withSQLConf in
    // runComparison -- this default (not referencing the object's own vals, which aren't
    // initialized yet when this runs as part of the inherited `spark` val's constructor-time
    // initialization) only matters for setup code that runs outside runComparison.
    SparkSession.builder()
      .master("local[4]")
      .appName(this.getClass.getCanonicalName)
      .config(SQLConf.SHUFFLE_PARTITIONS.key, 200)
      .getOrCreate()
  }

  /** `item_sk, rank_col` -- mirrors q44's post-HashAggregate shape (distinct decimal averages). */
  private def setupEmptyPartitionSpecTable(rows: Long): Unit = {
    spark.range(rows)
      .selectExpr(
        "id as item_sk",
        // decimal(13,7), narrow enough for the single-column fast path, like q44's rank_col.
        "cast(rand(42) * 100000 as decimal(13,7)) as rank_col")
      .createOrReplaceTempView("empty_partition_t")
  }

  /**
   * Same shape as [[setupEmptyPartitionSpecTable]], but `tiedFraction` of rows all share the
   * SAME winning value (`0.0`) instead of being distinct -- simulating many store items with
   * zero net profit at a sparsely-sold store, a plausible real `avg(ss_net_profit)` distribution
   * q44's synthetic uniform-random data above does not capture. RANK()'s admission test (see
   * HashRankGroupLimitAccumulator's class doc) always admits the very first (best) distinct
   * value regardless of its tie-group size -- only *later* slots are weight-gated -- so a huge
   * tie group at the winning value means a huge candidate list flows into the arena for that one
   * slot, independent of this branch's SPARK-61804 fallback-memory fix (which only bounds extra
   * JVM heap, not the underlying O(candidates) walk cost shared by both the hash and sort-based
   * implementations).
   */
  private def setupEmptyPartitionSpecTiedTable(rows: Long, tiedFraction: Double): Unit = {
    val tiedCount = (rows * tiedFraction).toLong
    spark.range(rows)
      .selectExpr(
        "id as item_sk",
        s"case when id < $tiedCount then cast(0 as decimal(13,7))" +
          " else cast(rand(42) * 100000 as decimal(13,7)) end as rank_col")
      .createOrReplaceTempView("empty_partition_t")
  }

  /** `s_state, total_sum` -- mirrors q70/q70a's post-HashAggregate shape. */
  private def setupNonEmptyPartitionSpecTable(rows: Long, numKeys: Int): Unit = {
    spark.range(rows)
      .selectExpr(
        s"cast(id % $numKeys as string) as s_state",
        "cast(rand(42) * 100000 as decimal(13,7)) as total_sum")
      .createOrReplaceTempView("non_empty_partition_t")
  }

  private def emptyPartitionSpecQuery: String =
    s"""
       |SELECT item_sk, rnk FROM (
       |  SELECT item_sk, rank() OVER (ORDER BY rank_col ASC) rnk FROM empty_partition_t
       |) WHERE rnk < ${LIMIT + 1}
       |""".stripMargin

  private def nonEmptyPartitionSpecQuery: String =
    s"""
       |SELECT s_state, rnk FROM (
       |  SELECT s_state, rank() OVER (PARTITION BY s_state ORDER BY total_sum DESC) rnk
       |  FROM non_empty_partition_t
       |) WHERE rnk < ${LIMIT + 1}
       |""".stripMargin

  /**
   * One-shot diagnostic, run outside the timed Benchmark loop: executes `query` once under both
   * hash-pushdown settings, printing (a) whether a `WindowGroupLimitExec` actually appears and is
   * hash-eligible, and (b) that operator's own `peakMemory`/`numOutputRows` metrics. Uses
   * `queryExecution.toRdd.foreach`, not `.collect()`/`.noop()` -- both of those build a *separate*
   * re-planned `QueryExecution` (`Dataset.rddQueryExecution` / the `noop` write command's own
   * planning), so metrics read off the original `df.queryExecution.executedPlan` afterward would
   * always read a never-executed plan (permanently zero) -- see SPARK-61804's own regression test
   * for this exact pitfall.
   */
  private def diagnose(label: String, query: String): Unit = {
    // scalastyle:off println
    println(s"--- diagnostics: $label ---")
    Seq(true, false).foreach { enabled =>
      withSQLConf(SQLConf.WINDOW_GROUP_LIMIT_HASH_PUSHDOWN_ENABLED.key -> enabled.toString) {
        val df = spark.sql(query)
        df.queryExecution.toRdd.foreach(_ => ())
        val plan = df.queryExecution.executedPlan
        val groupLimits = collectWithSubqueries(plan) { case w: WindowGroupLimitExec => w }
        val shapes = groupLimits.map { w =>
          val peak = w.metrics.get("peakMemory").map(_.value)
          val rows = w.metrics.get("numOutputRows").map(_.value)
          s"mode=${w.mode} isHashEligible=${w.isHashEligible} peakMemory=$peak numOutputRows=$rows"
        }
        println(
          s"  hashPushdown=$enabled -> ${groupLimits.length} WindowGroupLimit node(s): " +
            shapes.mkString("; "))
      }
    }
    // scalastyle:on println
  }

  private def runComparison(
      sectionLabel: String, query: String, rows: Long, shufflePartitions: Int): Unit = {
    withSQLConf(SQLConf.SHUFFLE_PARTITIONS.key -> shufflePartitions.toString) {
      val benchmark = new Benchmark(sectionLabel, rows, output = output)
      val nDisabled = "hash pushdown disabled (sort-based, baseline)"
      val nEnabled = "hash pushdown enabled"
      benchmark.addCase(nDisabled, numIters = ITERS) { _ =>
        withSQLConf(SQLConf.WINDOW_GROUP_LIMIT_HASH_PUSHDOWN_ENABLED.key -> "false") {
          spark.sql(query).noop()
        }
      }
      benchmark.addCase(nEnabled, numIters = ITERS) { _ =>
        withSQLConf(SQLConf.WINDOW_GROUP_LIMIT_HASH_PUSHDOWN_ENABLED.key -> "true") {
          spark.sql(query).noop()
        }
      }
      benchmark.run()
    }
  }

  override def runBenchmarkSuite(mainArgs: Array[String]): Unit = {
    runBenchmark("Section A - empty partitionSpec (q44-shape), row-count sweep") {
      A_ROWS.foreach { rows =>
        setupEmptyPartitionSpecTable(rows)
        if (rows == A_ROWS.head) {
          diagnose(s"empty partitionSpec, rows=$rows, shuffle=$A_SHUFFLE_PARTITIONS",
            emptyPartitionSpecQuery)
        }
        runComparison(
          s"RANK, empty partitionSpec, limit=$LIMIT, $rows rows, " +
            s"$A_SHUFFLE_PARTITIONS shuffle partitions",
          emptyPartitionSpecQuery, rows, A_SHUFFLE_PARTITIONS)
      }
    }

    runBenchmark("Section B - empty partitionSpec (q44-shape), shuffle-partition-count sweep") {
      setupEmptyPartitionSpecTable(B_ROWS)
      B_SHUFFLE_PARTITIONS.foreach { parts =>
        runComparison(
          s"RANK, empty partitionSpec, limit=$LIMIT, $B_ROWS rows, $parts shuffle partitions",
          emptyPartitionSpecQuery, B_ROWS, parts)
      }
    }

    runBenchmark("Section C - non-empty partitionSpec (q70/q70a-shape), Final-only") {
      setupNonEmptyPartitionSpecTable(C_ROWS, C_NUM_KEYS)
      diagnose(s"non-empty partitionSpec, rows=$C_ROWS, keys=$C_NUM_KEYS",
        nonEmptyPartitionSpecQuery)
      runComparison(
        s"RANK, partitionSpec=[s_state] ($C_NUM_KEYS keys), limit=$LIMIT, $C_ROWS rows",
        nonEmptyPartitionSpecQuery, C_ROWS, A_SHUFFLE_PARTITIONS)
    }

    // Section D: real q44 data skew hypothesis -- a huge tie group at the *winning* value
    // (plausible for avg(ss_net_profit) at a sparsely-sold store: many items average exactly
    // $0). Section A's uniform-random rank_col has essentially zero ties, so it cannot surface
    // this. RANK()'s admission test always admits the very first distinct value regardless of
    // its tie-group size (see setupEmptyPartitionSpecTiedTable's doc) -- this sweeps how heavy
    // that one tie group needs to get before the hash path's O(candidates) arena walk becomes
    // slower than the sort-based baseline's O(candidates log candidates) sort of the same rows.
    runBenchmark("Section D - empty partitionSpec, heavy tie at winning value (q44 data-skew" +
        " hypothesis)") {
      D_TIED_FRACTIONS.foreach { tiedFraction =>
        setupEmptyPartitionSpecTiedTable(D_ROWS, tiedFraction)
        diagnose(s"empty partitionSpec, rows=$D_ROWS, tiedFraction=$tiedFraction",
          emptyPartitionSpecQuery)
        runComparison(
          s"RANK, empty partitionSpec, limit=$LIMIT, $D_ROWS rows, " +
            s"${(tiedFraction * 100).toInt}% tied at winning value",
          emptyPartitionSpecQuery, D_ROWS, A_SHUFFLE_PARTITIONS)
      }
    }
  }
}
