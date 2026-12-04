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

package org.apache.spark.sql.execution.joins

import org.apache.spark.sql.{DataFrame, QueryTest}
import org.apache.spark.sql.catalyst.plans.ExistenceJoin
import org.apache.spark.sql.execution.{SparkPlan, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class SortMergeJoinRangeIndexSuite extends QueryTest with SharedSparkSession
    with AdaptiveSparkPlanHelper {

  // Exceeds the threshold smjConfigs pins below (16, the feature's own former shipped
  // default -- see smjConfigs), so a single equi-key group of this size actually builds and
  // probes a range index instead of falling back to the n <= threshold linear-scan path
  // exercised by the first (small) test below.
  private val largeGroupSize = 20
  // Streamed rows per equi key in the engaged tests: above RangeGroupProbe.MIN_PROBES_BEFORE_BUILD
  // (128), so every group they probe crosses the amortization gate and the tests exercise the
  // real admission policy rather than a lowered one.
  private val probesPerGroup = 134
  // Distinct equi keys so the optimizer keeps a real equi join (constant keys become cartesian).
  private val equiKeyBuckets = 20
  private val rangeSpanWidth = 10

  private def smjConfigs: Seq[(String, String)] = Seq(
    SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
    SQLConf.BROADCAST_RANGE_JOIN_ENABLED.key -> "false",
    SQLConf.PREFER_SORTMERGEJOIN.key -> "true",
    SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
    SQLConf.SHUFFLE_PARTITIONS.key -> "4",
    // The config ships disabled (-1) by default; pin the feature's own former default here
    // so every "engages the index" test below keeps exercising the real admission policy
    // regardless of what's currently shipped.
    SQLConf.SORT_MERGE_JOIN_RANGE_INDEX_THRESHOLD.key -> "16")

  // Uses AdaptiveSparkPlanHelper's collect, not SparkPlan.collect, so a plan still wrapped in
  // AdaptiveSparkPlanExec (e.g. the one AQE test below, before its query ever executes) is
  // traversed into as well; behaves identically to plan.collect for a non-adaptive plan.
  private def collectSortMergeJoin(plan: SparkPlan): Seq[SortMergeJoinExec] =
    collect(plan) { case j: SortMergeJoinExec => j }

  /** The generated Java source for every whole-stage codegen stage in `df`'s plan. */
  private def generatedCode(df: DataFrame): String = {
    df.queryExecution.executedPlan.collect {
      case stage: WholeStageCodegenExec => stage.doCodeGen()._2.body
    }.mkString("\n")
  }

  /**
   * Checks `joined` against a range-index-disabled baseline across codegen on and off.
   *
   * @param expectIndexed when true, assert that at least one equi-key group was actually
   *                      range-indexed (`numRangeIndexedGroups` metric > 0), so a regression
   *                      that silently disables indexing (while still producing correct
   *                      results via the linear-scan fallback) is caught.
   * @param expectFallback when true, assert that at least one group fell back to a linear scan
   *                       (`numRangeIndexFallbackGroups` metric > 0) and that no group was
   *                       range-indexed.
   * @param expectNeverAttempted when true, assert that no group ever attempted a build
   *                             (`numRangeIndexedGroups` and `numRangeIndexFallbackGroups` both
   *                             0) - the common one-to-many shape where every eligible group is
   *                             probed by exactly one streamed row, so `RangeGroupProbe.Session
   *                             .onProbe`'s deferred-build gate never fires.
   */
  private def checkAgainstBaseline(
      joined: => DataFrame,
      configs: Seq[(String, String)],
      expectIndexed: Boolean = false,
      expectFallback: Boolean = false,
      expectNeverAttempted: Boolean = false): Unit = {
    for (codegen <- Seq(true, false)) {
      val runConfigs = configs :+ (SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString)
      val baseline = withSQLConf(
        runConfigs :+ SQLConf.SORT_MERGE_JOIN_RANGE_INDEX_THRESHOLD.key -> "-1": _*) {
        joined.collect()
      }
      withSQLConf(runConfigs: _*) {
        // Evaluate the by-name `joined` exactly once: `checkAnswer` must execute the very same
        // plan instance inspected below, or the metrics read afterward belong to a different,
        // never-executed physical plan and stay at zero.
        val df = joined
        val plan = df.queryExecution.executedPlan
        val smj = collectSortMergeJoin(plan)
        assert(smj.nonEmpty, plan)
        assert(smj.forall(_.supportCodegen))
        checkAnswer(df, baseline)
        if (expectIndexed) {
          assert(smj.map(_.metrics("numRangeIndexedGroups").value).sum > 0,
            s"expected the range index to engage (numRangeIndexedGroups was 0):\n$plan")
        }
        if (expectFallback) {
          assert(smj.map(_.metrics("numRangeIndexFallbackGroups").value).sum > 0,
            s"expected a fallback to linear scan (numRangeIndexFallbackGroups was 0):\n$plan")
          assert(smj.map(_.metrics("numRangeIndexedGroups").value).sum == 0,
            s"expected no group to be range-indexed when exercising the fallback path:\n$plan")
        }
        if (expectNeverAttempted) {
          // isRangeIndexEnabled reflects plan-time recognition (rangeProbeSpec.isDefined),
          // independent of the runtime metrics checked below. Without this, the same zero/zero
          // metric reading would also be produced by a regression where the range condition is
          // no longer recognized at all (rangeProbeSpec = None, no Session ever created) -- a
          // silent, untested loss of the feature for this join shape, not the intended
          // deferred-build behavior.
          assert(smj.forall(_.isRangeIndexEnabled),
            s"expected the range condition to still be recognized, so a zero/zero metric " +
              s"reading reflects deferred build, not a regression that stopped recognizing " +
              s"the range condition entirely:\n$plan")
          assert(smj.map(_.metrics("numRangeIndexedGroups").value).sum == 0 &&
            smj.map(_.metrics("numRangeIndexFallbackGroups").value).sum == 0,
            s"expected every eligible group to be probed exactly once and never attempt a " +
              s"build (neither indexed nor fallback):\n$plan")
        }
      }
    }
  }

  // Each equi key has `probesPerGroup` non-overlapping [lo, hi] sub-ranges (benchmark shape).
  // Every fixture below that serves as a streamed side uses `probesPerGroup` rows per key so
  // the group crosses the probe gate; buffered-side fixtures use `largeGroupSize` when the
  // tests only need a group above the row threshold.
  private def largeGroupSpans(): DataFrame =
    spark.range(equiKeyBuckets.toLong * probesPerGroup).selectExpr(
      s"id % $equiKeyBuckets as s_id",
      s"(id div $equiKeyBuckets) * $rangeSpanWidth as lo",
      s"(id div $equiKeyBuckets) * $rangeSpanWidth + ${rangeSpanWidth - 1} as hi")

  private def largeGroupEvents(): DataFrame =
    spark.range(equiKeyBuckets.toLong * probesPerGroup).selectExpr(
      s"id % $equiKeyBuckets as e_id",
      s"((id div $equiKeyBuckets) % $probesPerGroup) * $rangeSpanWidth + " +
        s"${rangeSpanWidth / 2} as event_pt")

  private def largeGroupMisses(): DataFrame =
    spark.range(equiKeyBuckets.toLong * probesPerGroup).selectExpr(
      s"id % $equiKeyBuckets as e_id",
      s"${probesPerGroup * rangeSpanWidth} + id as event_pt")

  private def pointCond(events: DataFrame, spans: DataFrame) =
    events("e_id") === spans("s_id") &&
      events("event_pt") >= spans("lo") && events("event_pt") <= spans("hi")

  // Composite (two-column) equi key: `e_id2`/`s_id2` is a deterministic function of
  // `e_id`/`s_id`, so the equi-key grouping is identical to the single-key fixtures above, but
  // RangeGroupProbe.createSpec now receives two equi expressions per side (exercising
  // BindReferences over a multi-column equiLeftKeys/equiRightKeys), unlike every other test in
  // this suite which only ever binds one. Its range keys (`event_pt`/`lo`/`hi`) are disjoint
  // from its equi keys, so this does not exercise createSpec's AttributeSet overlap guard --
  // see "sort merge inner join never engages the index when a range key overlaps an equi key"
  // below for that.
  private def largeGroupEventsTwoKeyEqui(): DataFrame =
    spark.range(equiKeyBuckets.toLong * probesPerGroup).selectExpr(
      s"id % $equiKeyBuckets as e_id",
      s"(id % $equiKeyBuckets) % 2 as e_id2",
      s"((id div $equiKeyBuckets) % $probesPerGroup) * $rangeSpanWidth + " +
        s"${rangeSpanWidth / 2} as event_pt")

  private def largeGroupSpansTwoKeyEqui(): DataFrame =
    spark.range(equiKeyBuckets.toLong * probesPerGroup).selectExpr(
      s"id % $equiKeyBuckets as s_id",
      s"(id % $equiKeyBuckets) % 2 as s_id2",
      s"(id div $equiKeyBuckets) * $rangeSpanWidth as lo",
      s"(id div $equiKeyBuckets) * $rangeSpanWidth + ${rangeSpanWidth - 1} as hi")

  private def twoKeyEquiCond(events: DataFrame, spans: DataFrame) =
    events("e_id") === spans("s_id") && events("e_id2") === spans("s_id2") &&
      events("event_pt") >= spans("lo") && events("event_pt") <= spans("hi")

  // Zero-padded string columns: `RangeIndex.longKey` has no order-preserving long encoding for
  // strings, so these route to the boxed `IntervalIndex`/`PointIndex` family instead of the
  // long-keyed `LongIntervalIndex`/`LongPointIndex` family every other test above exercises.
  // Zero-padding keeps string ordering consistent with the underlying numeric ordering.
  private def largeGroupSpansString(): DataFrame =
    spark.range(equiKeyBuckets.toLong * largeGroupSize).selectExpr(
      s"id % $equiKeyBuckets as s_id",
      s"lpad(cast((id div $equiKeyBuckets) * $rangeSpanWidth as string), 6, '0') as lo",
      s"lpad(cast((id div $equiKeyBuckets) * $rangeSpanWidth + ${rangeSpanWidth - 1} " +
        s"as string), 6, '0') as hi")

  private def largeGroupEventsString(): DataFrame =
    spark.range(equiKeyBuckets.toLong * probesPerGroup).selectExpr(
      s"id % $equiKeyBuckets as e_id",
      s"lpad(cast(((id div $equiKeyBuckets) % $largeGroupSize) * $rangeSpanWidth + " +
        s"${rangeSpanWidth / 2} as string), 6, '0') as event_pt")

  // String-keyed partial-range builders (boxed PointIndex family). Uses `+ 1` rather than the
  // Long partial-range test's `- 1` so every value stays non-negative: lpad pads a negative
  // number's string form (e.g. "-1") on the left with zeros, which does not preserve numeric
  // ordering.
  private def largeGroupSpansStringPartial(): DataFrame =
    spark.range(equiKeyBuckets.toLong * largeGroupSize).selectExpr(
      s"id % $equiKeyBuckets as s_id",
      s"lpad(cast(id div $equiKeyBuckets as string), 6, '0') as s_b")

  private def largeGroupEventsStringPartial(): DataFrame =
    spark.range(equiKeyBuckets.toLong * probesPerGroup).selectExpr(
      s"id % $equiKeyBuckets as e_id",
      s"lpad(cast((id div $equiKeyBuckets) + 1 as string), 6, '0') as e_a")

  test("sort merge range join keeps whole-stage codegen when range index is enabled") {
    val events = spark.range(0, 5, 1, 1)
      .selectExpr("id as e_id", "id as event_pt")
    val spans = spark.range(0, 5, 1, 1).selectExpr(
      "id as s_id", "id as lo", "(id + 10) as hi")
    val joined = events.hint("merge").join(spans.hint("merge"),
      events("e_id") === spans("s_id") &&
        events("event_pt") >= spans("lo") && events("event_pt") <= spans("hi"))
    withSQLConf(
      smjConfigs :+ SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true": _*) {
      val smj = collectSortMergeJoin(joined.queryExecution.executedPlan)
      assert(smj.nonEmpty)
      assert(smj.forall(_.supportCodegen))
    }
  }

  test("sort merge point-in-range inner join") {
    val events = spark.range(0, 50, 1, 4)
      .selectExpr("id as e_id", "id * 2 as event_pt")
    val spans = spark.range(0, 50, 1, 4).selectExpr(
      "id as s_id",
      "id as lo",
      "(id + 5) as hi")
    val cond = events("e_id") === spans("s_id") &&
      events("event_pt") >= spans("lo") && events("event_pt") <= spans("hi")
    def joined: DataFrame = events.hint("merge").join(spans.hint("merge"), cond)
    checkAgainstBaseline(joined, smjConfigs)
  }

  test("sort merge join falls back to a linear scan when maxBytes is exceeded") {
    // Drives the byte-budget fallback through SORT_MERGE_JOIN_RANGE_INDEX_MAX_BYTES end to
    // end (via SortMergeJoinExec/codegen), rather than only unit-testing
    // RangeGroupProbe.build directly as RangeGroupProbeSuite does; a 1-byte cap rejects
    // every group's nominal estimate before a build is attempted. This is also the only
    // end-to-end coverage of the attempted-then-rejected wiring that counts a fallback
    // metric: the spill-backed rejection reason cannot be driven this way, because a
    // spill-backed group pays a spill reader (at least a 1 MB read-ahead buffer) per probe,
    // and crossing the probe gate needs more of them than the test JVM's heap tolerates
    // reliably. That rejection reason stays unit-covered in RangeGroupProbeSuite.
    val events = largeGroupEvents()
    val spans = largeGroupSpans()
    val cond = pointCond(events, spans)
    val maxBytesConfigs = smjConfigs :+
      (SQLConf.SORT_MERGE_JOIN_RANGE_INDEX_MAX_BYTES.key -> "1")
    checkAgainstBaseline(
      events.hint("merge").join(spans.hint("merge"), cond),
      maxBytesConfigs,
      expectFallback = true)
  }

  test("sort merge point-in-range inner join engages index (buffered events)") {
    val events = largeGroupEvents()
    val spans = largeGroupSpans()
    val cond = pointCond(events, spans)
    checkAgainstBaseline(
      spans.hint("merge").join(events.hint("merge"), cond), smjConfigs, expectIndexed = true)
  }

  test("sort merge point-in-range inner join with a composite equi key engages the index") {
    val events = largeGroupEventsTwoKeyEqui()
    val spans = largeGroupSpansTwoKeyEqui()
    val cond = twoKeyEquiCond(events, spans)
    checkAgainstBaseline(
      events.hint("merge").join(spans.hint("merge"), cond), smjConfigs, expectIndexed = true)
  }

  test("sort merge inner join never engages the index when a range key overlaps an equi key") {
    // e_id is both the equi-join key and a range-predicate key (e_id BETWEEN lo AND hi), so
    // RangeGroupProbe.createSpec's AttributeSet overlap guard must return None: an index whose
    // probe key is also an already equi-bound attribute would double count that attribute.
    // Reuses the large, heavily-reused buffered group from the engaged tests above so a
    // regression that dropped or inverted the guard would actually build/attempt an index here.
    val events = spark.range(equiKeyBuckets.toLong).selectExpr("id as e_id")
    val spans = largeGroupSpans()
    val cond = events("e_id") === spans("s_id") &&
      events("e_id") >= spans("lo") && events("e_id") <= spans("hi")
    def joined: DataFrame = events.hint("merge").join(spans.hint("merge"), cond)
    for (codegen <- Seq(true, false)) {
      val runConfigs = smjConfigs :+ (SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString)
      val baseline = withSQLConf(
        runConfigs :+ SQLConf.SORT_MERGE_JOIN_RANGE_INDEX_THRESHOLD.key -> "-1": _*) {
        joined.collect()
      }
      withSQLConf(runConfigs: _*) {
        val df = joined
        val plan = df.queryExecution.executedPlan
        val smj = collectSortMergeJoin(plan)
        assert(smj.nonEmpty, plan)
        checkAnswer(df, baseline)
        assert(smj.forall(j => !j.isRangeIndexEnabled),
          s"a range key overlapping an equi key must never be recognized " +
            s"(RangeGroupProbe.createSpec returns None for it):\n$plan")
        assert(smj.forall(j => !j.metrics.contains("numRangeIndexedGroups") &&
          !j.metrics.contains("numRangeIndexFallbackGroups")),
          s"an overlapping range/equi key must never register range-index metrics:\n$plan")
      }
    }
  }

  test("sort merge join never recognizes a range key that could throw, under ANSI mode") {
    // `event_pt % denom` can throw DIVIDE_BY_ZERO under ANSI mode when `denom` is 0; the
    // surrounding `denom != 0 AND ...` is only safe because the join condition's AND
    // short-circuits before ever evaluating it for a zero-denominator row.
    // RangeGroupProbe.createSpec must reject this range key
    // (ExprUtils.canEvaluateUnconditionally) so the index probe -- which runs ahead of that
    // short-circuit -- can never throw where the plain condition wouldn't.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val events = spark.range(equiKeyBuckets.toLong * probesPerGroup).selectExpr(
        s"id % $equiKeyBuckets as e_id",
        s"((id div $equiKeyBuckets) % $probesPerGroup) * $rangeSpanWidth + " +
          s"${rangeSpanWidth / 2} as event_pt",
        s"(id div $equiKeyBuckets) % 7 as denom")
      val spans = largeGroupSpans()
      val expr = events("event_pt") % events("denom")
      val cond = events("e_id") === spans("s_id") && events("denom") =!= 0 &&
        expr >= spans("lo") && expr <= spans("hi")
      def joined: DataFrame = events.hint("merge").join(spans.hint("merge"), cond)
      for (codegen <- Seq(true, false)) {
        withSQLConf(smjConfigs :+
          (SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString): _*) {
          val df = joined
          val plan = df.queryExecution.executedPlan
          val smj = collectSortMergeJoin(plan)
          assert(smj.nonEmpty, plan)
          df.collect() // must not throw: AND still short-circuits around denom = 0 rows
          assert(smj.forall(j => !j.isRangeIndexEnabled),
            s"a range key that could throw must never be recognized:\n$plan")
        }
      }
    }
  }

  test("sort merge join never attempts to build an index for a group probed exactly once") {
    // Each buffered group has largeGroupSize (20) rows -- above the default threshold (16) --
    // but is matched by exactly one streamed row per equi-key, the common one-to-many join
    // shape (e.g. a unique dimension key joined to a skewed fact table) that
    // RangeGroupProbe.Session.onProbe's deferred-build gate exists to protect: the group must
    // never be attempted (neither indexed nor counted as a fallback), since a single probe is
    // always cheaper done as the plain linear scan it would have used anyway.
    // `event_pt` must genuinely vary with `id` (as every other fixture in this suite does),
    // not reduce to one value for every row: a value the optimizer can fold to a literal
    // doesn't reference the events side at all, so it legitimately rewrites the predicate
    // into a spans-only filter and the join loses its residual range condition entirely
    // (rangeProbeSpec = None) -- a different, untested-by-this-test way to reach the same
    // zero/zero metric reading. Picking sub-range `m = e_id` (valid since equiKeyBuckets ==
    // largeGroupSize) lands each key's one event in a distinct sub-range of its own group,
    // still exactly one streamed probe per buffered group.
    val events = spark.range(equiKeyBuckets.toLong).selectExpr(
      "id as e_id",
      s"(id % $equiKeyBuckets) * $rangeSpanWidth + ${rangeSpanWidth / 2} as event_pt")
    val spans = largeGroupSpans()
    val cond = pointCond(events, spans)
    checkAgainstBaseline(
      events.hint("merge").join(spans.hint("merge"), cond),
      smjConfigs,
      expectNeverAttempted = true)
  }

  test("never attempts a build at the benchmark's single-probe shape: large groups, " +
    "cached sources, one shuffle partition") {
    // The reuse-sweep (probe == groups) shape from SortMergeJoinRangeIndexBenchmark: each
    // buffered group holds `groupSize` non-overlapping sub-ranges, far above the default
    // threshold, but exactly one streamed row probes it. Sources are cached and the shuffle
    // has a single partition, matching the benchmark. The deferred-build gate must keep this
    // at zero build attempts, so the enabled plan pays only the same linear scan as the
    // disabled baseline; a leaked probe count would build one index per group.
    val groups = 200
    val groupSize = 1024
    val width = 10
    val spans = spark.range(groups.toLong * groupSize).selectExpr(
      s"id % $groups as s_id",
      s"(id div $groups) * $width as lo",
      s"(id div $groups) * $width + ${width - 1} as hi").cache()
    val events = spark.range(groups.toLong).selectExpr(
      s"id % $groups as e_id",
      s"((id div $groups) % $groupSize) * $width + ${width / 2} as event_pt").cache()
    try {
      spans.count()
      events.count()
      val cond = events("e_id") === spans("s_id") &&
        events("event_pt") >= spans("lo") && events("event_pt") <= spans("hi")
      val configs = smjConfigs.filterNot(_._1 == SQLConf.SHUFFLE_PARTITIONS.key) :+
        (SQLConf.SHUFFLE_PARTITIONS.key -> "1")
      checkAgainstBaseline(
        events.hint("merge").join(spans.hint("merge"), cond),
        configs,
        expectNeverAttempted = true)
    } finally {
      spans.unpersist()
      events.unpersist()
    }
  }

  test("a moderately reused group stays on the linear scan") {
    // 20 probes per group - above the row threshold (16) but below the probe threshold (128) -
    // so the shipped policy must leave every such group at parity with range indexing
    // disabled, building nothing.
    val events = spark.range(equiKeyBuckets.toLong * largeGroupSize).selectExpr(
      s"id % $equiKeyBuckets as e_id",
      s"((id div $equiKeyBuckets) % $largeGroupSize) * $rangeSpanWidth + " +
        s"${rangeSpanWidth / 2} as event_pt")
    val spans = largeGroupSpans()
    val cond = pointCond(events, spans)
    checkAgainstBaseline(
      events.hint("merge").join(spans.hint("merge"), cond),
      smjConfigs,
      expectNeverAttempted = true)
  }

  test("sort merge point-in-range left outer join engages the index for a large group") {
    val events = largeGroupEvents()
    val spans = largeGroupSpans()
    val cond = pointCond(events, spans)
    def joined: DataFrame = events.hint("merge").join(spans.hint("merge"), cond, "left")
    checkAgainstBaseline(joined, smjConfigs, expectIndexed = true)
    assertDirectIndexProbe(joined, classOf[LongIntervalIndex])
  }

  test("sort merge point-in-range left outer join probes only after the streamed-only " +
    "guard's early continue") {
    // When the condition also has a streamed-only conjunct and splitStreamedSideJoinCondition
    // hoists it, the guard is checked before createIterator ever calls beginProbe(), so a row
    // the guard rejects never starts a probe at all - there's nothing to finish, unlike the
    // match-loop early-exit case covered below.
    val events = largeGroupEvents()
    val spans = largeGroupSpans()
    // `e_id > 5` references only the streamed (left) side and is a total comparison (safe to
    // hoist per ExprUtils.canEvaluateUnconditionally, unlike e.g. `%`, which can throw): for
    // e_id <= 5 this is false for every row of that group, so once such a group is indexed
    // every later probe takes the guard's early-continue path instead of ever reaching the
    // inner candidate loop.
    val cond = pointCond(events, spans) && events("e_id") > 5
    def joined: DataFrame = events.hint("merge").join(spans.hint("merge"), cond, "left")
    withSQLConf(smjConfigs :+
      SQLConf.SPLIT_STREAMED_SIDE_JOIN_CONDITION.key -> "true" :+
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true": _*) {
      val code = generatedCode(joined)
      assert(!""".finishProbe\(\);\s*\n\s*continue;""".r.findFirstIn(code).isDefined,
        s"the guard's continue; must not need a finishProbe() call: no probe has started yet " +
          s"for a row the guard rejects:\n$code")
      val continueIdx = code.indexOf("continue;")
      val beginProbeIdx = code.indexOf(".beginProbe(")
      assert(continueIdx >= 0 && beginProbeIdx >= 0 && continueIdx < beginProbeIdx,
        s"expected the guard's continue; to appear before beginProbe() is ever called " +
          s"for a row:\n$code")
    }
  }

  test("sort merge point-in-range right outer join engages the index for a large group") {
    val events = largeGroupEvents()
    val spans = largeGroupSpans()
    val cond = pointCond(events, spans)
    def joined: DataFrame = spans.hint("merge").join(events.hint("merge"), cond, "right")
    checkAgainstBaseline(joined, smjConfigs, expectIndexed = true)
    assertDirectIndexProbe(joined, classOf[LongIntervalIndex])
  }

  test("sort merge point-in-range left semi join engages the index for a large group") {
    val events = largeGroupEvents()
    val spans = largeGroupSpans()
    val cond = pointCond(events, spans)
    // `joined` is a `def` rather than an intermediate val: `joined` is a by-name parameter of
    // checkAgainstBaseline, and a pre-built Dataset would memoize its executedPlan (and the
    // rangeProbeSpec lazily resolved from the FIRST conf under which the plan was built) on
    // first access, reusing the baseline (index-disabled) plan instance even after the conf is
    // flipped back to enabled.
    def joined: DataFrame = events.hint("merge").join(spans.hint("merge"), cond, "leftsemi")
    checkAgainstBaseline(joined, smjConfigs, expectIndexed = true)
    assertDirectIndexProbe(joined, classOf[LongIntervalIndex])
  }

  test("sort merge point-in-range left semi join calls finishProbe even when a streamed row " +
    "has no match") {
    // finishProbe() must run unconditionally once the candidate loop ends, not only inside the
    // branch that found a match: a match found on an early candidate breaks out of the loop
    // leaving RangeGroupProbe.Session.wrapOutstanding's iterator undrained and marked "in
    // flight", which would otherwise block spills for the rest of the group.
    val events = largeGroupEvents()
    val spans = largeGroupSpans()
    val cond = pointCond(events, spans)
    def joined: DataFrame = events.hint("merge").join(spans.hint("merge"), cond, "leftsemi")
    withSQLConf(smjConfigs :+ SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true": _*) {
      val code = generatedCode(joined)
      assert(""".finishProbe\(\);\s*\n\s*if \(shouldStop""".r.findFirstIn(code).isDefined,
        s"expected finishProbe() unconditionally before the shouldStop() check, " +
        s"not only inside the match-found branch:\n$code")
    }
  }

  test("sort merge point-in-range left anti join engages the index for a large group") {
    val events = largeGroupMisses()
    val spans = largeGroupSpans()
    val cond = pointCond(events, spans)
    def joined: DataFrame = events.hint("merge").join(spans.hint("merge"), cond, "leftanti")
    checkAgainstBaseline(joined, smjConfigs, expectIndexed = true)
    assertDirectIndexProbe(joined, classOf[LongIntervalIndex])
  }

  test("sort merge full outer join never engages the range index") {
    // FullOuter is the one join type RangeGroupProbe.createSpec explicitly excludes
    // (`case FullOuter => None`): it uses a dedicated scanner/codegen path
    // (SortMergeFullOuterJoinScanner/codegenFullOuter) that was never wired up to probe a
    // range index. Uses the same large, heavily-reused group as the engaged tests above so a
    // regression that wired FullOuter into the shared probe path would actually be exercised.
    val events = largeGroupEvents()
    val spans = largeGroupSpans()
    val cond = pointCond(events, spans)
    def joined: DataFrame = events.hint("merge").join(spans.hint("merge"), cond, "full")
    for (codegen <- Seq(true, false)) {
      val runConfigs = smjConfigs :+ (SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString)
      val baseline = withSQLConf(
        runConfigs :+ SQLConf.SORT_MERGE_JOIN_RANGE_INDEX_THRESHOLD.key -> "-1": _*) {
        joined.collect()
      }
      withSQLConf(runConfigs: _*) {
        val df = joined
        val plan = df.queryExecution.executedPlan
        val smj = collectSortMergeJoin(plan)
        assert(smj.nonEmpty, plan)
        checkAnswer(df, baseline)
        assert(smj.forall(j => !j.isRangeIndexEnabled),
          s"FullOuter must never recognize a range condition " +
            s"(RangeGroupProbe.createSpec returns None for it):\n$plan")
        assert(smj.forall(j => !j.metrics.contains("numRangeIndexedGroups") &&
          !j.metrics.contains("numRangeIndexFallbackGroups")),
          s"FullOuter must never register range-index metrics:\n$plan")
      }
    }
  }

  test("sort merge existence join engages the index for a large group") {
    import testImplicits._
    // Built from independent Scala tuples (not SQL arithmetic sharing a common base column)
    // so the equi key and the range bounds can never be traced back to a shared attribute by
    // projection pushdown. A query where both derive from the same underlying column (e.g.
    // `e_id = id % n` and `event_pt` computed from the same `id`) correctly trips
    // RangeGroupProbe.createSpec's overlap guard once the correlated-subquery rewrite delays
    // the projection past the join, which is the scenario this shape avoids.
    val eventsData = for (k <- 0 until equiKeyBuckets; i <- 0 until probesPerGroup) yield
      (k.toLong, i.toLong * rangeSpanWidth + rangeSpanWidth / 2)
    val spansData = for (k <- 0 until equiKeyBuckets; i <- 0 until probesPerGroup) yield
      (k.toLong, i.toLong * rangeSpanWidth, i.toLong * rangeSpanWidth + rangeSpanWidth - 1)
    val events = eventsData.toDF("e_id", "event_pt")
    val spans = spansData.toDF("s_id", "lo", "hi")
    events.createOrReplaceTempView("rangeIndexExistenceEvents")
    spans.createOrReplaceTempView("rangeIndexExistenceSpans")
    // The OR keeps the EXISTS result as a boolean rather than collapsing it into a plain
    // filter, which is what makes the optimizer's subquery rewrite emit an ExistenceJoin
    // (as opposed to a LeftSemi) here.
    val existsQuery =
      """
        |SELECT * FROM rangeIndexExistenceEvents e WHERE
        |  EXISTS (SELECT 1 FROM rangeIndexExistenceSpans s WHERE e.e_id = s.s_id
        |          AND e.event_pt >= s.lo AND e.event_pt <= s.hi)
        |  OR e.e_id < 0
      """.stripMargin
    withSQLConf(smjConfigs: _*) {
      val plan = spark.sql(existsQuery).queryExecution.executedPlan
      assert(collectSortMergeJoin(plan).exists(_.joinType.isInstanceOf[ExistenceJoin]),
        s"expected the plan to use an ExistenceJoin sort-merge join:\n$plan")
    }
    def joined: DataFrame = spark.sql(existsQuery)
    checkAgainstBaseline(joined, smjConfigs, expectIndexed = true)
    assertDirectIndexProbe(joined, classOf[LongIntervalIndex])
  }

  test("sort merge interval overlap inner join engages the index for a large group") {
    val n = equiKeyBuckets.toLong * probesPerGroup
    val spans = spark.range(n).selectExpr(
      s"id % $equiKeyBuckets as s_id",
      s"(id div $equiKeyBuckets) * $rangeSpanWidth as blo",
      s"(id div $equiKeyBuckets) * $rangeSpanWidth + 15 as bhi")
    val events = spark.range(n).selectExpr(
      s"id % $equiKeyBuckets as e_id",
      s"(id div $equiKeyBuckets) * $rangeSpanWidth as alo",
      s"(id div $equiKeyBuckets) * $rangeSpanWidth + 15 as ahi")
    val cond = events("e_id") === spans("s_id") &&
      events("alo") <= spans("bhi") && spans("blo") <= events("ahi")
    def joined: DataFrame = events.hint("merge").join(spans.hint("merge"), cond)
    checkAgainstBaseline(joined, smjConfigs, expectIndexed = true)
    // Two range keys per side (alo/ahi vs blo/bhi), unlike the point-in-range tests' single
    // probe key: exercises genCandidateExpr's two-key `else` branch in RangeIndexProbeCodegen.
    assertDirectIndexProbe(joined, classOf[LongIntervalIndex])
  }

  test("sort merge partial > inner join engages the index for a large group") {
    val n = equiKeyBuckets.toLong * probesPerGroup
    val spans = spark.range(n).selectExpr(
      s"id % $equiKeyBuckets as s_id",
      s"id div $equiKeyBuckets as s_b")
    val events = spark.range(n).selectExpr(
      s"id % $equiKeyBuckets as e_id",
      s"(id div $equiKeyBuckets) + 1 as e_a")
    val cond = events("e_id") === spans("s_id") && events("e_a") > spans("s_b")
    checkAgainstBaseline(
      events.hint("merge").join(spans.hint("merge"), cond), smjConfigs, expectIndexed = true)
  }

  test("sort merge partial < right outer join engages the index for a large group " +
    "(buffered side is physically left, i.e. BuildLeft)") {
    // RightOuter is the only join type whose buffered side is the physical left child
    // (SortMergeJoinExec.buildSide == BuildLeft). RangeProbeKind.forJoin's `isUpTo` computation
    // (`partial.leftIsLower == (buildSide == BuildLeft)`) is otherwise only ever exercised
    // with buildSide == BuildRight by the Inner-join partial-range tests above; passing `spans`
    // as the left argument to `.join` and `events` as the right, with "right" as the join type,
    // puts the buffered side (spans) on the physical left and exercises that branch.
    val n = equiKeyBuckets.toLong * probesPerGroup
    val spans = spark.range(n).selectExpr(
      s"id % $equiKeyBuckets as s_id",
      s"id div $equiKeyBuckets as s_b")
    val events = spark.range(n).selectExpr(
      s"id % $equiKeyBuckets as e_id",
      s"(id div $equiKeyBuckets) - 1 as e_a")
    val cond = events("e_id") === spans("s_id") && events("e_a") < spans("s_b")
    checkAgainstBaseline(
      spans.hint("merge").join(events.hint("merge"), cond, "right"),
      smjConfigs,
      expectIndexed = true)
  }

  /**
   * Asserts that whole-stage codegen probes `relationClass` directly (a cast-and-call spliced
   * into generated code by `RangeIndexProbeCodegen`), not through the interpreted
   * `RangeGroupProbe.Session.candidates` dispatch, and that the linear-scan fallback branch
   * (`matches.generateIterator()`) is still present alongside it for groups that don't qualify
   * for indexing. Fully-qualified class names are used (not simple names) so e.g. `PointIndex`
   * cannot accidentally match inside `LongPointIndex`.
   */
  private def assertDirectIndexProbe(joined: => DataFrame, relationClass: Class[_]): Unit = {
    withSQLConf(smjConfigs :+ SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true": _*) {
      val code = generatedCode(joined)
      assert(code.contains(s"(${relationClass.getName})"),
        s"expected a direct cast to ${relationClass.getName} in generated code:\n$code")
      assert(!code.contains(".candidates("),
        s"expected no interpreted Session.candidates dispatch in generated code:\n$code")
      assert(code.contains(".generateIterator()"),
        s"expected the linear-scan fallback branch to still be generated:\n$code")
    }
  }

  test("sort merge point-in-range inner join generates a direct LongIntervalIndex probe") {
    val events = largeGroupEvents()
    val spans = largeGroupSpans()
    val cond = pointCond(events, spans)
    def joined: DataFrame = events.hint("merge").join(spans.hint("merge"), cond)
    checkAgainstBaseline(joined, smjConfigs, expectIndexed = true)
    assertDirectIndexProbe(joined, classOf[LongIntervalIndex])
  }

  test("sort merge partial < inner join generates a direct LongPointIndex probe") {
    val n = equiKeyBuckets.toLong * probesPerGroup
    val spans = spark.range(n).selectExpr(
      s"id % $equiKeyBuckets as s_id",
      s"id div $equiKeyBuckets as s_b")
    val events = spark.range(n).selectExpr(
      s"id % $equiKeyBuckets as e_id",
      s"(id div $equiKeyBuckets) - 1 as e_a")
    val cond = events("e_id") === spans("s_id") && events("e_a") < spans("s_b")
    def joined: DataFrame = events.hint("merge").join(spans.hint("merge"), cond)
    checkAgainstBaseline(joined, smjConfigs, expectIndexed = true)
    assertDirectIndexProbe(joined, classOf[LongPointIndex])
  }

  test("sort merge point-in-range inner join generates a direct IntervalIndex probe " +
    "for string keys") {
    val events = largeGroupEventsString()
    val spans = largeGroupSpansString()
    val cond = pointCond(events, spans)
    def joined: DataFrame = events.hint("merge").join(spans.hint("merge"), cond)
    checkAgainstBaseline(joined, smjConfigs, expectIndexed = true)
    assertDirectIndexProbe(joined, classOf[IntervalIndex])
  }

  test("sort merge partial > inner join generates a direct PointIndex probe for string keys") {
    val spans = largeGroupSpansStringPartial()
    val events = largeGroupEventsStringPartial()
    val cond = events("e_id") === spans("s_id") && events("e_a") > spans("s_b")
    def joined: DataFrame = events.hint("merge").join(spans.hint("merge"), cond)
    checkAgainstBaseline(joined, smjConfigs, expectIndexed = true)
    assertDirectIndexProbe(joined, classOf[PointIndex])
  }

  test("sort merge join nodeName never reports rangeIndex, isRangeIndexEnabled does") {
    val events = largeGroupEvents()
    val spans = largeGroupSpans()
    val cond = pointCond(events, spans)
    withSQLConf(smjConfigs: _*) {
      val joined = events.hint("merge").join(spans.hint("merge"), cond)
      val smj = collectSortMergeJoin(joined.queryExecution.executedPlan).head
      assert(smj.isRangeIndexEnabled,
        "expected the range condition to be recognized at plan time")
      assert(!smj.nodeName.contains("rangeIndex"),
        s"nodeName must not reflect range-index recognition: ${smj.nodeName}")

      // isSkewJoin's own `(skew=true)` nodeName suffix (ShuffledJoin.nodeName) is unaffected.
      val skewed = smj.copy(isSkewJoin = true)
      assert(skewed.nodeName.contains("(skew=true)") && !skewed.nodeName.contains("rangeIndex"))
    }
    withSQLConf(smjConfigs :+ SQLConf.SORT_MERGE_JOIN_RANGE_INDEX_THRESHOLD.key -> "-1": _*) {
      val joined = events.hint("merge").join(spans.hint("merge"), cond)
      val smj = collectSortMergeJoin(joined.queryExecution.executedPlan).head
      assert(!smj.isRangeIndexEnabled,
        "expected the range condition not to be recognized when the feature is disabled")
      assert(!smj.metrics.contains("numRangeIndexedGroups") &&
        !smj.metrics.contains("numRangeIndexFallbackGroups"),
        s"expected no rangeIndex metrics when the feature is disabled: ${smj.metrics.keys}")
    }
  }

  test("non-range sort merge join does not register range-index metrics") {
    withSQLConf(smjConfigs: _*) {
      val df = spark.range(10).hint("merge").join(spark.range(10).hint("merge"), "id")
      val smj = collectSortMergeJoin(df.queryExecution.executedPlan)
      assert(smj.nonEmpty)
      assert(smj.forall(!_.metrics.contains("numRangeIndexedGroups")))
      assert(smj.forall(!_.metrics.contains("numRangeIndexFallbackGroups")))
    }
  }

  test("sort merge point-in-range inner join: some streamed rows miss within an " +
    "indexed group") {
    // P0 regression test: before SortMergeJoinEvaluatorFactory's InnerLike advanceNext
    // if -> while fix, a streamed row whose equi key matches an indexed group but whose
    // range key overlaps nothing in it crashed with NoSuchElementException on the
    // interpreted path (codegen off) -- an equi-key match guarantees a non-empty buffer,
    // but once that group is range-indexed, candidatesFor can still legitimately return an
    // empty iterator for a miss, which the old code's innermost `if` (instead of `while`)
    // fell through into .next() on. Unions matches (largeGroupEvents) and misses
    // (largeGroupMisses) into one streamed side so the same indexed group gets genuine hits
    // and misses, with codegen toggled off and on by checkAgainstBaseline.
    val events = largeGroupEvents().unionByName(largeGroupMisses())
    val spans = largeGroupSpans()
    val cond = pointCond(events, spans)
    checkAgainstBaseline(
      events.hint("merge").join(spans.hint("merge"), cond), smjConfigs, expectIndexed = true)
  }

  test("sort merge point-in-range left outer join: NULL range key within an indexed group") {
    // Left outer, not inner: for an inner join, the optimizer infers an IsNotNull filter on
    // event_pt from the join condition and pushes it below the join, so a NULL-range row
    // never actually reaches the physical join operator to begin with. An outer join's
    // null-supplying (streamed) side gets no such inferred filter, so this is the shape that
    // actually exercises RangeIndexProbe/candidatesFor with a genuinely NULL probe key.
    val nullEvents = spark.range(equiKeyBuckets.toLong).selectExpr(
      "id as e_id", "CAST(NULL AS BIGINT) as event_pt")
    val events = largeGroupEvents().unionByName(nullEvents)
    val spans = largeGroupSpans()
    val cond = pointCond(events, spans)
    checkAgainstBaseline(
      events.hint("merge").join(spans.hint("merge"), cond, "left"),
      smjConfigs,
      expectIndexed = true)
  }

  test("sort merge point-in-range left outer join: an unmatched streamed row immediately " +
    "before a large indexed group does not poison it") {
    // Regression test for b860ee39c35's RangeGroupProbe.Session.onProbe empty-probe guard:
    // before it, a streamed row whose equi key has no buffered match at all
    // (bufferedMatches.length == 0) still called onProbe via codegen's unconditional
    // beginProbe call, which could latch buildAttempted = true and make the very next,
    // unrelated group never get indexed. Uses a single equi key (0) and a single shuffle
    // partition -- not the suite's usual equiKeyBuckets = 20 groups -- and asserts
    // numRangeIndexedGroups == 1 exactly: with 20 groups and only one of them adjacent to the
    // poisoning row, the other 19 would still get indexed even with the bug reintroduced, so
    // a loose sum > 0 check (as this test originally had) would never actually fail. Covers
    // both an unmatched key (-1) and a NULL key immediately preceding the real group, each
    // sorting before it (NULLS FIRST, then ascending).
    // id % 1, not a literal: a hardcoded constant key is foldable, and FoldablePropagation
    // substitutes it for every reference to the column, collapsing the equi-join condition
    // down to a one-sided filter with no attribute from the other side -- no longer
    // recognizable as an equi-join key at all, so the planner falls back to a
    // BroadcastNestedLoopJoin instead of SortMergeJoinExec. id % 1 always evaluates to 0 too,
    // but depends on a column reference, so it is never classified as foldable.
    val spans = spark.range(largeGroupSize.toLong).selectExpr(
      "id % 1 as s_id",
      s"id * $rangeSpanWidth as lo",
      s"id * $rangeSpanWidth + ${rangeSpanWidth - 1} as hi")
    val matchedEvents = spark.range(probesPerGroup.toLong).selectExpr(
      "id % 1 as e_id",
      s"(id % $largeGroupSize) * $rangeSpanWidth + ${rangeSpanWidth / 2} as event_pt")
    val precedingRows = spark.sql(
      "select * from values (cast(-1 as bigint), cast(0 as bigint)), " +
        "(cast(null as bigint), cast(0 as bigint)) as t(e_id, event_pt)")
    val events = precedingRows.unionByName(matchedEvents)
    val cond = pointCond(events, spans)
    val configs = smjConfigs.filterNot(_._1 == SQLConf.SHUFFLE_PARTITIONS.key) :+
      (SQLConf.SHUFFLE_PARTITIONS.key -> "1")
    // joined is a def, not a val: a val would memoize its first-accessed executedPlan (built
    // under the -1 baseline config below) and keep returning that same disabled-index plan
    // once the config flips back to enabled -- see assertDirectIndexProbe's own doc above.
    def joined: DataFrame = events.hint("merge").join(spans.hint("merge"), cond, "left")
    val baseline = withSQLConf(
      configs :+ SQLConf.SORT_MERGE_JOIN_RANGE_INDEX_THRESHOLD.key -> "-1": _*) {
      joined.collect()
    }
    withSQLConf(configs: _*) {
      val df = joined
      val plan = df.queryExecution.executedPlan
      val smj = collectSortMergeJoin(plan)
      assert(smj.nonEmpty, plan)
      checkAnswer(df, baseline)
      assert(smj.map(_.metrics("numRangeIndexedGroups").value).sum == 1,
        s"expected exactly the one real group to be indexed, not poisoned by the " +
          s"preceding unmatched/NULL-key rows:\n$plan")
    }
  }

  test("sort merge point-in-range inner join engages the index for Double range keys, " +
    "including NaN/-0.0/+0.0/Infinity") {
    // Edge values on both sides: events (probe) alone would only exercise NaN/-0.0/Infinity
    // as probe keys, not as build-side bounds, leaving LongIntervalIndex.apply's handling of
    // them as lo/hi untested.
    import testImplicits._
    val spansEdgeRows =
      Seq((0L, Double.NaN, Double.NaN), (0L, -0.0d, 0.0d)).toDF("s_id", "lo", "hi")
    val spans = spark.range(equiKeyBuckets.toLong * probesPerGroup).selectExpr(
      s"id % $equiKeyBuckets as s_id",
      s"cast((id div $equiKeyBuckets) * $rangeSpanWidth as double) as lo",
      s"cast((id div $equiKeyBuckets) * $rangeSpanWidth + ${rangeSpanWidth - 1} as double) as hi")
      .unionByName(spansEdgeRows)
    val edgeRows = Seq(
      (0L, Double.NaN), (0L, -0.0d), (0L, 0.0d),
      (0L, Double.PositiveInfinity), (0L, Double.NegativeInfinity)).toDF("e_id", "event_pt")
    val events = largeGroupEvents()
      .selectExpr("e_id", "cast(event_pt as double) as event_pt")
      .unionByName(edgeRows)
    val cond = pointCond(events, spans)
    checkAgainstBaseline(
      events.hint("merge").join(spans.hint("merge"), cond), smjConfigs, expectIndexed = true)
  }

  test("sort merge point-in-range inner join engages the index for a UTF8_LCASE string " +
    "range key") {
    // Spans use an 'A' prefix, events a lowercase 'a' prefix on the same digit suffix: under
    // UTF8_BINARY ordering 'a' (0x61) sorts strictly after 'A' (0x41), so every probe would
    // compare >= every span's lo but never <= any span's hi, producing zero matches; only
    // under genuine UTF8_LCASE case-insensitive comparison do these actually overlap. A test
    // using the same case on both sides (as this one originally did) can't tell a correctly
    // collation-aware index from one that silently fell back to binary ordering internally,
    // since plain digits have no case to get wrong.
    val spans = spark.range(equiKeyBuckets.toLong * probesPerGroup).selectExpr(
      s"id % $equiKeyBuckets as s_id",
      s"concat('A', lpad(cast((id div $equiKeyBuckets) * $rangeSpanWidth as string), 6, '0')) " +
        "collate UTF8_LCASE as lo",
      s"concat('A', lpad(cast((id div $equiKeyBuckets) * $rangeSpanWidth + " +
        s"${rangeSpanWidth - 1} as string), 6, '0')) collate UTF8_LCASE as hi")
    val events = spark.range(equiKeyBuckets.toLong * probesPerGroup).selectExpr(
      s"id % $equiKeyBuckets as e_id",
      s"concat('a', lpad(cast(((id div $equiKeyBuckets) % $probesPerGroup) * " +
        s"$rangeSpanWidth + ${rangeSpanWidth / 2} as string), 6, '0')) " +
        "collate UTF8_LCASE as event_pt")
    val cond = pointCond(events, spans)
    checkAgainstBaseline(
      events.hint("merge").join(spans.hint("merge"), cond), smjConfigs, expectIndexed = true)
  }

  test("sort merge point-in-range inner join engages the index for mixed-precision " +
    "Decimal range keys") {
    val spans = spark.range(equiKeyBuckets.toLong * probesPerGroup).selectExpr(
      s"id % $equiKeyBuckets as s_id",
      s"cast((id div $equiKeyBuckets) * $rangeSpanWidth as decimal(10,2)) as lo",
      s"cast((id div $equiKeyBuckets) * $rangeSpanWidth + ${rangeSpanWidth - 1} " +
        "as decimal(10,2)) as hi")
    val events = largeGroupEvents().selectExpr(
      "e_id", "cast(event_pt as decimal(30,2)) as event_pt")
    val cond = pointCond(events, spans)
    checkAgainstBaseline(
      events.hint("merge").join(spans.hint("merge"), cond), smjConfigs, expectIndexed = true)
  }

  test("sort merge point-in-range inner join normalizes a reversed buffered interval " +
    "(lo > hi)") {
    val spans = largeGroupSpans().selectExpr(
      "s_id", "if(s_id % 2 = 0, hi, lo) as lo", "if(s_id % 2 = 0, lo, hi) as hi")
    val events = largeGroupEvents()
    val cond = pointCond(events, spans)
    checkAgainstBaseline(
      events.hint("merge").join(spans.hint("merge"), cond), smjConfigs, expectIndexed = true)
  }

  test("sort merge point-in-range inner join: NULL buffered range bounds mixed into an " +
    "otherwise-valid indexed group") {
    // Disables constraint propagation: otherwise InferFiltersFromConstraints infers
    // IsNotNull(lo)/IsNotNull(hi) from this inner join's own condition and pushes them below
    // spans, filtering nullSpans out before it ever reaches SMJ's bufferedMatches (the same
    // reason the NULL-range-key test above uses an outer join instead). Disabling the rule
    // here, rather than switching join types, is what actually lets a NULL buffered bound
    // reach RangeGroupProbe.build/RangeRelation's index-building path.
    val nullSpans = spark.range(equiKeyBuckets.toLong).selectExpr(
      "id as s_id", "CAST(NULL AS BIGINT) as lo", "CAST(NULL AS BIGINT) as hi")
    val spans = largeGroupSpans().unionByName(nullSpans)
    val events = largeGroupEvents()
    val cond = pointCond(events, spans)
    checkAgainstBaseline(
      events.hint("merge").join(spans.hint("merge"), cond),
      smjConfigs :+ (SQLConf.CONSTRAINT_PROPAGATION_ENABLED.key -> "false"),
      expectIndexed = true)
  }

  test("sort merge point-in-range inner join completes under LIMIT while an index is " +
    "in use") {
    // largeGroupEvents()/largeGroupSpans() would not actually exercise this: every streamed
    // row there hits its span, so LIMIT(5) stops after only 5 probes -- far below
    // MIN_PROBES_BEFORE_BUILD (128) -- leaving numRangeIndexedGroups at 0 and never building
    // an index to begin with. Uses a single equi key and a single shuffle partition instead,
    // with more rows available (300) than the limit (200) asks for, so the limit actually
    // cuts the stream short after the probe gate has already been crossed, exercising
    // TaskCompletionListener/shouldStop() cleanup while a group's index is still held.
    val groupSize = 30
    val reuse = 300
    val limit = 200
    // id % 1, not a literal constant -- see the poisoning test above for why a hardcoded
    // constant key gets folded away, losing the equi-join entirely.
    val spans = spark.range(groupSize.toLong).selectExpr(
      "id % 1 as s_id",
      s"id * $rangeSpanWidth as lo",
      s"id * $rangeSpanWidth + ${rangeSpanWidth - 1} as hi")
    val events = spark.range(reuse.toLong).selectExpr(
      "id % 1 as e_id",
      s"(id % $groupSize) * $rangeSpanWidth + ${rangeSpanWidth / 2} as event_pt")
    val cond = pointCond(events, spans)
    val configs = smjConfigs.filterNot(_._1 == SQLConf.SHUFFLE_PARTITIONS.key) :+
      (SQLConf.SHUFFLE_PARTITIONS.key -> "1")
    withSQLConf(configs: _*) {
      val limited = events.hint("merge").join(spans.hint("merge"), cond).limit(limit)
      val plan = limited.queryExecution.executedPlan
      val smj = collectSortMergeJoin(plan)
      assert(smj.nonEmpty, plan)
      assert(limited.collect().length == limit)
      assert(smj.map(_.metrics("numRangeIndexedGroups").value).sum > 0,
        s"expected the range index to actually be in use before LIMIT cuts the stream " +
          s"short (numRangeIndexedGroups was 0):\n$plan")
    }
  }

  test("sort merge point-in-range inner join engages the index under AQE") {
    // equiKeyBuckets' 20 evenly-sized groups never actually cross OptimizeSkewedJoin's
    // threshold, so this does not exercise a real skew split (and SKEW_JOIN_ENABLED stays at
    // its own AQE-on default of true regardless, requiring no explicit config here) -- just
    // that indexing still engages once AQE is responsible for planning/finalizing the stage.
    //
    // Not routed through checkAgainstBaseline: that helper reads smj's metrics from a
    // SortMergeJoinExec reference captured from executedPlan *before* triggering execution,
    // which is fine for a non-adaptive plan (a fixed object throughout), but under AQE the
    // pre-execution snapshot's join node is not guaranteed to be the same object instance
    // that actually executes and accumulates metrics once adaptive re-planning finalizes the
    // plan. Capture plan/smj after checkAnswer has forced execution instead.
    val events = largeGroupEvents()
    val spans = largeGroupSpans()
    val cond = pointCond(events, spans)
    val aqeConfigs = smjConfigs.filterNot(_._1 == SQLConf.ADAPTIVE_EXECUTION_ENABLED.key) :+
      (SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true")
    def joined: DataFrame = events.hint("merge").join(spans.hint("merge"), cond)
    val baseline = withSQLConf(
      aqeConfigs :+ SQLConf.SORT_MERGE_JOIN_RANGE_INDEX_THRESHOLD.key -> "-1": _*) {
      joined.collect()
    }
    withSQLConf(aqeConfigs: _*) {
      val df = joined
      checkAnswer(df, baseline)
      val plan = df.queryExecution.executedPlan
      val smj = collectSortMergeJoin(plan)
      assert(smj.nonEmpty, plan)
      assert(smj.map(_.metrics("numRangeIndexedGroups").value).sum > 0,
        s"expected the range index to engage under AQE (numRangeIndexedGroups was 0):\n$plan")
    }
  }
}
