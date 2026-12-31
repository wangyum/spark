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
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.execution.window.WindowGroupLimitExec
import org.apache.spark.sql.internal.SQLConf

/**
 * Benchmark comparing the streaming hash-based partial WindowGroupLimitExec (see
 * [[SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_ENABLED]]) against the sort-based baseline, for a
 * top-1 `ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC) = 1` query, across these
 * key-distribution scenarios:
 *   - low-cardinality, clustered: `k` is derived from contiguous `id` blocks, so each of the
 *     `numPartitions` map-side partitions holds a disjoint sub-range of the `numKeys` distinct
 *     keys, each in one contiguous run -- the intended best case (a tiny hash map, touched with
 *     good cache locality, and no map-side sort needed).
 *   - low-cardinality, scattered: the same `numKeys` distinct keys and the same per-key row count
 *     per partition, but `k` is assigned by `pmod(xxhash64(id), numKeys)`, decorrelated from `id`
 *     order, so every partition's hash map ends up holding close to the full `numKeys` entries,
 *     visited in random order -- compaction is identical to the clustered case, but every
 *     `insertOrUpdate` call is a cache-unfriendly jump to one of up to `numKeys` live entries
 *     instead of repeatedly touching the same hot one.
 *   - high-cardinality: neither approach can reduce rows; the adaptive bypass should engage early
 *     for the hash path (see `spark.sql.execution.windowGroupLimitHashPartial.min*`). Run with
 *     `k = id`, which arrives already ordered, so the sort-based baseline's sort is close to free
 *     and the hash path has nothing to save (its worst case), and with `k = xxhash64(id)`, which
 *     arrives in random order, so the baseline has to sort all of it.
 *   - wide key space, scattered: a key space much wider relative to `minRows`, where the windowed
 *     compaction ratio only crosses `minCompaction` after several periodic checks, not the first
 *     or second (see `HashTop1LimitIterator.lastWindowRatio`'s trend-based patience).
 *   - mixed distribution: the key distribution changes partway through a single partition, from
 *     unique keys to low-cardinality scattered ones, exercising the periodic re-probe that can
 *     recover real compaction after an earlier bypass (see `HashTop1LimitIterator.reprobeRows`).
 *   - string key, composite key, skewed key and wide rows: scattered keys over a `STRING`
 *     partition key and over a (`BIGINT`, `STRING`) composite key (both use the generic hash map
 *     rather than the single-long one), a heavily skewed `BIGINT` key (a few hot keys repeat a
 *     lot, a long tail barely repeats), and rows of about 500 bytes (20 string payload columns),
 *     where copying a row into the table dominates.
 *   - table larger than its limit: the wide key space, string key, composite key and wide rows
 *     scenarios also run with the hash table limited to a few MB (a test-only setting, see
 *     `WindowGroupLimitExec.HASH_PARTIAL_TEST_MAX_BYTES_KEY`), so the table fills up and moves its
 *     rows to the sorter.
 *
 * `v` is `xxhash64(id)` rather than `id` itself so the sort-based baseline is not handed an input
 * already (reverse-)sorted within each clustered run, which `SortExec` would otherwise resolve in
 * a single near-linear pass and make the comparison meaningless.
 *
 * To run this benchmark:
 * {{{
 *   1. build/sbt "sql/Test/runMain
 *        org.apache.spark.sql.execution.benchmark.WindowGroupLimitHashPartialBenchmark"
 *   2. generate result: SPARK_GENERATE_BENCHMARK_FILES=1 build/sbt "sql/Test/runMain
 *        org.apache.spark.sql.execution.benchmark.WindowGroupLimitHashPartialBenchmark"
 *      Results will be written to
 *      "benchmarks/WindowGroupLimitHashPartialBenchmark-results.txt".
 * }}}
 */
object WindowGroupLimitHashPartialBenchmark extends SqlBasedBenchmark {

  // Adds the sort-based baseline and the hash-based fix, plus the fix with a small table limit when
  // `smallMaxBytes` is given, to see how it behaves once the table no longer fits.
  private def addBaselineFixCases(
      benchmark: Benchmark,
      query: () => DataFrame,
      smallMaxBytes: Option[String] = None): Unit = {
    val cases = Seq[(String, Boolean, Option[String])](
      ("baseline (sort-based Partial)", false, None),
      ("fix (PartialHash)", true, None)) ++
      smallMaxBytes.map(b => (s"fix (PartialHash, table limited to $b)", true, Some(b)))
    cases.foreach { case (label, enabled, maxBytes) =>
      benchmark.addCase(label) { _ =>
        val confs = Seq(SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_ENABLED.key -> enabled.toString) ++
          maxBytes.map(WindowGroupLimitExec.HASH_PARTIAL_TEST_MAX_BYTES_KEY -> _)
        withSQLConf(confs: _*) {
          query().noop()
        }
      }
    }
    // The window is rewritten into a hash aggregation of the TopOne function, with adaptive
    // partial aggregation, which reduces the final stage as well.
    benchmark.addCase("fix (TopOne aggregate)") { _ =>
      withSQLConf(
        SQLConf.WINDOW_TOP_ONE_TO_AGGREGATE_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key -> "true") {
        query().noop()
      }
    }
  }

  private def top1Query(keyExpr: String, n: Long, numPartitions: Int): DataFrame = {
    top1QueryOver(Seq(s"$keyExpr as k", "xxhash64(id) as v"), "k", n, numPartitions)
  }

  // Top-1 per `partitionBy` over a table whose columns are the SQL expressions in `columns`, one
  // of which must be `v`.
  private def top1QueryOver(
      columns: Seq[String],
      partitionBy: String,
      n: Long,
      numPartitions: Int): DataFrame = {
    spark.range(0, n, 1, numPartitions)
      .selectExpr(columns: _*)
      .createOrReplaceTempView("window_group_limit_hash_partial_t")
    spark.sql(
      s"""
         |SELECT * FROM window_group_limit_hash_partial_t
         |QUALIFY ROW_NUMBER() OVER (PARTITION BY $partitionBy ORDER BY v DESC) = 1
         |""".stripMargin)
  }

  override def runBenchmarkSuite(mainArgs: Array[String]): Unit = {
    val n = 20L << 20 // ~20M rows
    val numKeys = 200000 // matches AdaptivePartialAggregationBenchmark's low-cardinality scale
    val numPartitions = 8

    runBenchmark("low-cardinality, clustered (each partition owns a disjoint key range)") {
      val benchmark = new Benchmark("window top-1, low card, clustered", n, output = output)
      addBaselineFixCases(benchmark,
        () => top1Query(s"cast(id / ${n / numKeys} as bigint)", n, numPartitions))
      benchmark.run()
    }

    runBenchmark("low-cardinality, scattered (same key count, randomly interleaved)") {
      val benchmark = new Benchmark("window top-1, low card, scattered", n, output = output)
      addBaselineFixCases(benchmark,
        () => top1Query(s"pmod(xxhash64(id), $numKeys)", n, numPartitions))
      benchmark.run()
    }

    runBenchmark("high-cardinality (unique keys, already ordered)") {
      val benchmark = new Benchmark("window top-1, high card, ordered", n, output = output)
      addBaselineFixCases(benchmark, () => top1Query("id", n, numPartitions))
      benchmark.run()
    }

    runBenchmark("high-cardinality (unique keys, random order)") {
      val benchmark = new Benchmark("window top-1, high card, random order", n, output = output)
      addBaselineFixCases(benchmark, () => top1Query("xxhash64(id)", n, numPartitions))
      benchmark.run()
    }

    // A key space much wider relative to `minRows` (default 10000): 1M keys over 500k rows per
    // partition, matching a production regression this scenario was built to reproduce locally.
    // The windowed compaction ratio only crosses `minCompaction` (1.05) after about 6 periodic
    // checks here (~6% of the partition), far more patience than the other scenarios above need.
    val wideNumKeys = 1000000
    val wideRowsPerPartition = 500000L
    val wideN = wideRowsPerPartition * numPartitions
    runBenchmark("wide key space, scattered (slow-to-converge compaction)") {
      val benchmark = new Benchmark("window top-1, wide key space, scattered", wideN,
        output = output)
      addBaselineFixCases(benchmark,
        () => top1Query(s"pmod(xxhash64(id), $wideNumKeys)", wideN, numPartitions),
        smallMaxBytes = Some("8m"))
      benchmark.run()
    }

    // A key distribution that changes partway through the partition: default minRows = 10000
    // means a periodic re-probe (see HashTop1LimitIterator.reprobeRows) is attempted every
    // 2,000,000 pass-through rows. The first 2.5M rows are unique keys (bypass triggers quickly,
    // and one re-probe attempt lands inside this segment and fails). The remaining 10M rows have
    // only 5000 scattered keys; the next re-probe lands here and should recover real compaction
    // for the rest of the partition, which a one-shot, never-reconsidered bypass could not.
    val mixedUniqueRows = 2500000L
    val mixedLowCardRows = 10000000L
    val mixedN = mixedUniqueRows + mixedLowCardRows
    runBenchmark("mixed distribution (unique then low-card, single partition)") {
      val benchmark = new Benchmark("window top-1, mixed distribution", mixedN, output = output)
      addBaselineFixCases(benchmark, () => top1Query(
        s"case when id < $mixedUniqueRows then id else pmod(xxhash64(id), 5000) + 1000000000 end",
        mixedN, 1))
      benchmark.run()
    }

    runBenchmark("string key, scattered (generic hash map)") {
      val benchmark = new Benchmark("window top-1, string key", n, output = output)
      addBaselineFixCases(benchmark,
        () => top1Query(s"concat('user_', cast(pmod(xxhash64(id), $numKeys) as string))",
          n, numPartitions),
        smallMaxBytes = Some("4m"))
      benchmark.run()
    }

    // 500 x 400 = 200,000 distinct (k1, k2) combinations, the same count as `numKeys` above.
    runBenchmark("composite key (bigint, string), scattered (generic hash map)") {
      val benchmark = new Benchmark("window top-1, composite key", n, output = output)
      addBaselineFixCases(benchmark,
        () => top1QueryOver(
          Seq("pmod(xxhash64(id), 500) as k1",
            "concat('c', cast(pmod(xxhash64(id, 7), 400) as string)) as k2",
            "xxhash64(id) as v"),
          "k1, k2", n, numPartitions),
        smallMaxBytes = Some("4m"))
      benchmark.run()
    }

    // `u` is uniform in [0, 1), so `u^3 * keys` puts about 1% of the rows on key 0 and thins out
    // quickly: a few hot keys repeat a lot, while most of the tail barely repeats.
    runBenchmark("skewed key (hot keys plus a long tail)") {
      val benchmark = new Benchmark("window top-1, skewed key", n, output = output)
      addBaselineFixCases(benchmark,
        () => top1Query(
          "cast(pow(pmod(xxhash64(id), 1000000) / 1000000.0, 3.0) * 1000000 as bigint)",
          n, numPartitions))
      benchmark.run()
    }

    // About 500 bytes per row: copying a row into the table, or into the sorter, is the main cost.
    val rowsWide = 4L << 20
    runBenchmark("wide rows (20 string payload columns), scattered") {
      val benchmark = new Benchmark("window top-1, wide rows", rowsWide, output = output)
      val payloads = (1 to 20).map { i =>
        s"concat('w$i-', cast(id % 977 as string), '-xxxxxxxxxxxxxxxxxxxx') as c$i"
      }
      addBaselineFixCases(benchmark,
        () => top1QueryOver(
          Seq(s"pmod(xxhash64(id), $numKeys) as k", "xxhash64(id) as v") ++ payloads,
          "k", rowsWide, numPartitions),
        smallMaxBytes = Some("16m"))
      benchmark.run()
    }
  }
}
