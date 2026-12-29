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
 *   - high-cardinality: `k = id`, so neither approach can reduce rows; the adaptive bypass should
 *     engage early for the hash path (see `spark.sql.execution.windowGroupLimitHashPartial.min*`).
 *   - wide key space, scattered: a key space much wider relative to `minRows`, where the windowed
 *     compaction ratio only crosses `minCompaction` after several periodic checks, not the first
 *     or second (see `HashTop1LimitIterator.lastWindowRatio`'s trend-based patience).
 *   - mixed distribution: the key distribution changes partway through a single partition, from
 *     unique keys to low-cardinality scattered ones, exercising the periodic re-probe that can
 *     recover real compaction after an earlier bypass (see `HashTop1LimitIterator.reprobeRows`).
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

  private def addBaselineFixCases(benchmark: Benchmark, query: () => DataFrame): Unit = {
    Seq(false, true).foreach { enabled =>
      val label = if (enabled) "fix (PartialHash)" else "baseline (sort-based Partial)"
      benchmark.addCase(label) { _ =>
        withSQLConf(SQLConf.WINDOW_GROUP_LIMIT_HASH_PARTIAL_ENABLED.key -> enabled.toString) {
          query().noop()
        }
      }
    }
  }

  private def top1Query(keyExpr: String, n: Long, numPartitions: Int): DataFrame = {
    spark.range(0, n, 1, numPartitions)
      .selectExpr(s"$keyExpr as k", "xxhash64(id) as v")
      .createOrReplaceTempView("window_group_limit_hash_partial_t")
    spark.sql(
      """
        |SELECT k, v FROM window_group_limit_hash_partial_t
        |QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC) = 1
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

    runBenchmark("high-cardinality (unique keys)") {
      val benchmark = new Benchmark("window top-1, high card", n, output = output)
      addBaselineFixCases(benchmark, () => top1Query("id", n, numPartitions))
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
        () => top1Query(s"pmod(xxhash64(id), $wideNumKeys)", wideN, numPartitions))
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
  }
}
