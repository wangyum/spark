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

import java.io.Serializable

import scala.util.control.NonFatal

import org.apache.spark.TaskContext
import org.apache.spark.internal.Logging
import org.apache.spark.internal.LogKeys.{NUM_BYTES, NUM_ROWS, THRESHOLD}
import org.apache.spark.memory.{MemoryConsumer, MemoryMode}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeSet, BindReferences,
  Expression, ExprUtils}
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, BuildSide}
import org.apache.spark.sql.catalyst.planning.ExtractRangeJoinKeys
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.execution.ExternalAppendOnlyUnsafeRowArray
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.internal.SQLConf

/**
 * Encapsulates per-equi-key group range index management, budgeting, and candidate probing.
 */
private[joins] object RangeGroupProbe extends Logging {

  // --- Public API ----------------------------------------------------------------------------

  /**
   * `buildSide` names the caller's streamed/buffered split (e.g. `SortMergeJoinExec.buildSide`),
   * passed in instead of re-derived from `joinType` here so the two can't drift apart.
   */
  def createSpec(
      condition: Option[Expression],
      joinType: JoinType,
      equiLeftKeys: Seq[Expression],
      equiRightKeys: Seq[Expression],
      leftOutput: Seq[Attribute],
      rightOutput: Seq[Attribute],
      buildSide: BuildSide,
      conf: SQLConf): Option[Spec] = {
    val threshold = conf.sortMergeJoinRangeIndexThreshold
    if (threshold < 0) {
      return None
    }
    joinType match {
      case FullOuter => None
      case _ =>
        condition.flatMap { cond =>
          ExtractRangeJoinKeys.fromJoinCondition(
              cond, AttributeSet(leftOutput), AttributeSet(rightOutput)).flatMap {
            case (leftRange, rightRange, kind) =>
              val equiRefs = AttributeSet(equiLeftKeys ++ equiRightKeys)
              val rangeAttrs = leftRange ++ rightRange
              // A range key shared with an equi-key is already covered by the sort-merge
              // comparison. A range key that may throw (e.g. a division or an unsafe cast)
              // must stay behind the join condition's own short-circuit evaluation instead
              // of being evaluated unconditionally by the index probe, which runs ahead of
              // that short-circuit.
              if (AttributeSet(rangeAttrs).intersect(equiRefs).nonEmpty ||
                  !rangeAttrs.forall(ExprUtils.canEvaluateUnconditionally)) {
                None
              } else {
                val (streamOutput, bufferOutput, streamRange, bufferRange) = buildSide match {
                  case BuildRight => (leftOutput, rightOutput, leftRange, rightRange)
                  case BuildLeft => (rightOutput, leftOutput, rightRange, leftRange)
                }
                val boundBufferKeys = BindReferences.bindReferences(bufferRange, bufferOutput)
                val boundStreamKeys = BindReferences.bindReferences(streamRange, streamOutput)
                val probeKind = RangeProbeKind.forJoin(kind, buildSide)
                Some(new Spec(
                  boundBufferKeys,
                  boundStreamKeys,
                  probeKind,
                  threshold,
                  conf.sortMergeJoinRangeIndexMaxBytes))
              }
          }
        }
    }
  }

  def build(
      matches: ExternalAppendOnlyUnsafeRowArray,
      spec: Spec,
      consumer: MemoryConsumer,
      onBuildError: Throwable => Unit = null): Handle = {
    val n = matches.length
    if (!spec.isEligible(matches)) {
      return null
    }

    // Reserved ahead of RangeRelation(...) below to cover the structural index arrays and
    // transient staging allocated during sorting (see `Spec.peakBuildBytes`). Row payloads
    // already buffered in `matches` are referenced zero-copy, so wide rows with 100+ columns
    // add no extra allocation.
    val peakBytes = spec.peakBuildBytes(matches)
    val acquired = consumer.acquireMemory(peakBytes)
    if (acquired < peakBytes) {
      if (acquired > 0) consumer.freeMemory(acquired)
      return null
    }

    // This code was previously only reachable through the opt-in BroadcastRangeJoinExec path;
    // it is now reachable from sort-merge join's hot path whenever the (opt-in)
    // SORT_MERGE_JOIN_RANGE_INDEX_THRESHOLD is enabled, so an exception here (e.g. from one
    // of RangeRelation's invariant checks) must not fail the query. Tracks bytes acquired so
    // far in a var, rather than relying on a fixed quantity, so the catch block below releases
    // exactly what this attempt is holding at the point it failed.
    var heldBytes = acquired
    try {
      val relation = RangeRelation(
        matches.generateIterator(), spec.boundBufferKeys, spec.probeKind.indexKind,
        Some(n), copyRows = false)
      // peakBuildBytes above is based on the group's real row bytes, not a schema guess, but
      // remains an approximation of the index build's actual staging cost; check it against
      // indexEstimatedSize's real, structural footprint measurement so TaskMemoryManager's
      // accounting never under- (or permanently over-) counts this consumer's usage.
      val actualBytes = relation.indexEstimatedSize

      if (actualBytes > spec.maxBytes) {
        // The real footprint exceeds the configured cap even though the pre-admission estimate
        // didn't predict it; release and fall back instead of silently exceeding maxBytes.
        consumer.freeMemory(heldBytes)
        return null
      }

      val allocatedBytes = if (actualBytes > heldBytes) {
        val extra = actualBytes - heldBytes
        val extraAcquired = consumer.acquireMemory(extra)
        if (extraAcquired < extra) {
          if (extraAcquired > 0) consumer.freeMemory(extraAcquired)
          consumer.freeMemory(heldBytes)
          return null
        }
        heldBytes += extraAcquired
        heldBytes
      } else if (actualBytes < heldBytes) {
        // peakBuildBytes's transient-staging margin (boxed key/row tuples, sort scratch space)
        // is garbage now that transform() has returned; release it instead of permanently
        // over-counting this consumer's usage for the rest of the group's lifetime.
        consumer.freeMemory(heldBytes - actualBytes)
        heldBytes = actualBytes
        heldBytes
      } else {
        heldBytes
      }

      new Handle(relation, allocatedBytes, spec.boundStreamKeys, spec.probeKind)
    } catch {
      case NonFatal(e) =>
        if (heldBytes > 0) consumer.freeMemory(heldBytes)
        if (onBuildError != null) {
          onBuildError(e)
        } else {
          logWarning(log"range index build failed for a buffered group of " +
            log"${MDC(NUM_ROWS, n)} rows; falling back to a linear scan", e)
        }
        null
    }
  }

  def release(handle: Handle, consumer: MemoryConsumer): Unit = {
    if (handle != null && handle.allocatedBytes > 0) {
      consumer.freeMemory(handle.allocatedBytes)
    }
  }

  // --- Public API: supporting types ------------------------------------------------------------
  // Spec/SessionFactory/Handle/Session below are consumed across files (SortMergeJoinExec's
  // rangeProbeSpec field, SortMergeJoinEvaluatorFactory's SessionFactory param, and Session's
  // methods spliced directly into SortMergeJoinExec's generated codegen) -- not file-private.

  /**
   * Probes a buffered group must receive before its index is built, so the one-time build
   * cost is paid only once the linear rescans it replaces would have cost about as much. See
   * SortMergeJoinRangeIndexBenchmark-results.txt's reuse sweep (groupSize=1024) for the
   * current numbers this threshold is set against, rather than hardcoding them here where
   * they'd silently go stale the next time the benchmark is re-run. A cost-model constant,
   * not a user-facing config; revisit if those numbers no longer support it.
   */
  private[joins] val MIN_PROBES_BEFORE_BUILD = 128

  final class Spec(
      val boundBufferKeys: Seq[Expression],
      val boundStreamKeys: Seq[Expression],
      val probeKind: RangeProbeKind,
      val threshold: Int,
      val maxBytes: Long) extends Serializable {

    /**
     * Whether the build keys map to one order-preserving long (`RangeIndex.longKey`), fixed
     * for the life of the plan. Computed once here instead of per group build, and consulted
     * by codegen (`RangeIndexProbeCodegen`) to pick the concrete index class and key encoding
     * without re-deriving it from `boundBufferKeys` on every probe.
     */
    val usesLongKeys: Boolean = RangeIndex.canMapKeysToLong(boundBufferKeys)

    /**
     * Fixed per-row overhead of the index's own bookkeeping arrays once built - `lows`/`highs`/
     * `maxHighs` for an interval index, or just the key array for a point index. Under
     * zero-copy indexing the row's own payload is never counted here at all - only the index's
     * key storage and, separately, the `Array[InternalRow]` reference slot that
     * `estimatedRetainedBytes`/`peakBuildBytes` add on top of this. For `usesLongKeys`, where
     * every bound is a primitive long, this matches
     * `LongIntervalIndex`/`LongPointIndex`'s zero-copy `indexEstimatedSize` (itself fixed O(1)
     * arithmetic, not `SizeEstimator`-based) up to a small, size-independent constant from the
     * backing arrays' own object headers - negligible next to the per-row term; see
     * `perRowKeyBytes` for the boxed-key case.
     */
    private val keyOverhead: Long = probeKind.indexKind match {
      case IntervalIndexKind => 24L // lows, highs, and maxHighs: one primitive long each
      case PointIndexKind => 8L // one primitive long key
    }

    /** Boxed key values the index owns per row - one deep copy per range-join build key (a
     * point-in-range interval index has one build key reused as both bounds, so it deep-copies
     * only once; an interval-overlap index has two) - used to project a boxed key's per-row
     * cost from the group's average buffered-row width below. */
    private val boxedKeysPerRow: Int = boundBufferKeys.length

    /**
     * Per-row key storage cost. For `usesLongKeys`, every bound the index stores is a primitive
     * long (`RangeIndex.longKey`) regardless of the original column's declared type, so the
     * fixed `keyOverhead` constant closely approximates it (see its own doc for the small,
     * size-independent gap). Otherwise `IntervalIndex`/`PointIndex` deep-copy
     * the raw key value via `InternalRow.copyValue` - a cost that scales with the key's width
     * (e.g. a `StringType` range bound) - which `keyOverhead` alone does not capture. Since the
     * key is a subset of the row, the group's own already-measured average buffered-row size
     * (`bufferSize / length`) is a conservative, pre-build proxy for it that never
     * under-counts.
     */
    private def perRowKeyBytes(matches: ExternalAppendOnlyUnsafeRowArray): Long = {
      if (usesLongKeys) {
        keyOverhead
      } else {
        val avgRowBytes = matches.bufferSize / math.max(1L, matches.length)
        math.max(keyOverhead, boxedKeysPerRow * avgRowBytes)
      }
    }

    /**
     * Estimated final, persisted structural footprint of the built index: per-row index
     * bookkeeping (`perRowKeyBytes` for the key array(s), plus 8 bytes for the
     * `Array[InternalRow]` reference slot). Under zero-copy indexing (`copyRows = false`), the
     * index directly references the immutable rows already buffered in
     * `ExternalAppendOnlyUnsafeRowArray`, so row payload data (which can be huge for wide tables
     * with 100+ columns) is not duplicated and does not count toward the index's memory
     * footprint.
     */
    def estimatedRetainedBytes(matches: ExternalAppendOnlyUnsafeRowArray): Long =
      matches.length * (perRowKeyBytes(matches) + 8L)

    /**
     * Budget to request from `TaskMemoryManager` before calling `transform()`, covering the
     * final retained index footprint plus the transient staging `transform()` allocates and
     * discards while sorting and building: 48 bytes/row approximates that transient staging cost.
     * None of it is retained in the final relation; `build()` releases the unused portion back
     * once it measures the real footprint.
     */
    def peakBuildBytes(matches: ExternalAppendOnlyUnsafeRowArray): Long =
      matches.length * (perRowKeyBytes(matches) + 48L)

    /**
     * Whether this group's row count alone already rules out ever being a real index
     * candidate: either permanently empty (no buffered row ever matches the streamed side,
     * reachable when `threshold` is configured down to its minimum legal value of 0 - at any
     * `threshold >= 1` this is already implied by the second clause) or simply below
     * `threshold`. Shared by `isEligible` (which must also reject a permanently empty group)
     * and `Session.declineBuild` (which must *not* count or log a fallback for a group that
     * was never a candidate in the first place), so the two can't drift apart on this
     * question the way they once did.
     */
    def rowCountRulesOut(matches: ExternalAppendOnlyUnsafeRowArray): Boolean =
      matches.length == 0 || matches.length < threshold

    /**
     * `matches.bufferSize`, consulted by `estimatedRetainedBytes` for boxed keys, is
     * only valid while `!isSpillBacked`; short-circuiting on that check first, before it is
     * reached, keeps this safe for a spill-backed group.
     */
    def isEligible(matches: ExternalAppendOnlyUnsafeRowArray): Boolean = {
      !rowCountRulesOut(matches) && !matches.isSpillBacked &&
        estimatedRetainedBytes(matches) <= maxBytes
    }
  }

  /**
   * Driver-to-executor factory bundling the plan-level range probe specification and its
   * runtime metrics. Used by `SortMergeJoinEvaluatorFactory` and whole-stage codegen to
   * instantiate task-scoped `Session` instances on executors.
   */
  final case class SessionFactory(
      spec: Spec,
      numIndexedMetric: SQLMetric = null,
      numFallbackMetric: SQLMetric = null,
      numErrorMetric: SQLMetric = null) extends Serializable {
    def createSession(): Session =
      Session(spec, numIndexedMetric, numFallbackMetric, numErrorMetric)
  }

  final class Handle private[RangeGroupProbe] (
      val relation: RangeRelation,
      val allocatedBytes: Long,
      boundStreamKeys: Seq[Expression],
      probeKind: RangeProbeKind) {

    // Only the interpreted path ever calls candidates(); whole-stage codegen probes
    // `relation` directly via generated code and never touches this closure, so building
    // it eagerly for every indexed group would waste an allocation on the codegen path.
    private lazy val candidateFn: InternalRow => Iterator[InternalRow] =
      RangeIndexProbe.makeCandidateFn(relation, boundStreamKeys, probeKind)

    def candidates(streamedRow: InternalRow): Iterator[InternalRow] = candidateFn(streamedRow)
  }

  /**
   * Stateful execution controller for a single task partition: memory budgeting, index
   * build/release lifecycle, metrics, and task-completion cleanup. Extends `MemoryConsumer`
   * directly since `spill()` only needs the reentrancy guard below.
   *
   * `taskContext` is a constructor parameter, not a field, because the superclass constructor
   * call (`taskContext.taskMemoryManager()`) runs before any `this`-bound field is
   * initialized.
   */
  final class Session private (
      taskContext: TaskContext,
      val spec: Spec,
      numIndexedMetric: SQLMetric = null,
      numFallbackMetric: SQLMetric = null,
      numErrorMetric: SQLMetric = null)
    extends MemoryConsumer(taskContext.taskMemoryManager(), MemoryMode.ON_HEAP) with Logging {

    /**
     * A TaskMemoryManager request arriving while `releaseForSpill()` runs cannot re-enter the
     * manager, since `releaseForSpill()` only frees memory this consumer already holds and
     * never acquires any. A self-triggered request - one raised by this consumer's own
     * `acquireMemory` - returns 0 instead, rather than freeing the very memory that request is
     * still trying to obtain.
     */
    override def spill(size: Long, trigger: MemoryConsumer): Long =
      if (trigger eq this) 0L else releaseForSpill()

    private[this] var currentHandle: Handle = _
    private[this] var probeCount: Int = 0
    private[this] var buildAttempted: Boolean = false

    /**
     * Whether a caller is still reading a candidate iterator handed out for `currentHandle`
     * (see `beginProbe`). While a probe is in-flight, `currentHandle`'s relation stays
     * reachable - and thus heap-resident - so `releaseForSpill` declines to free
     * TaskMemoryManager accounting immediately, setting `pendingSpill` instead to reclaim the
     * index as soon as the in-flight probe finishes. A plain flag set before the caller reads
     * any candidate row, so a TaskMemoryManager spill callback reading it never triggers a
     * side effect on the candidate iterator itself.
     */
    private[this] var probing: Boolean = false
    private[this] var pendingSpill: Boolean = false

    /** Whether a build-failure stack trace has already been logged at WARN for this task;
     * past the first one, further failures in the same task log at DEBUG instead, so a
     * recurring build-time bug across many groups in a skewed job doesn't flood the log with
     * duplicate stack traces. `numErrorMetric` still counts every occurrence either way. */
    private[this] var loggedBuildFailure: Boolean = false

    taskContext.addTaskCompletionListener[Unit](_ => resetGroup())

    private def onBuildError(matches: ExternalAppendOnlyUnsafeRowArray): Throwable => Unit = {
      e =>
        if (numErrorMetric != null) numErrorMetric += 1
        if (!loggedBuildFailure) {
          loggedBuildFailure = true
          logWarning(log"range index build failed for a buffered group of " +
            log"${MDC(NUM_ROWS, matches.length)} rows; falling back to a linear scan " +
            log"(further build failures in this task are logged at DEBUG)", e)
        } else {
          logDebug(s"range index build failed for a buffered group of ${matches.length} " +
            "rows; falling back to a linear scan (already logged once at WARN for this task)")
        }
    }

    /**
     * Called once per streamed row probing the buffered group, before `beginProbe`/
     * `candidates`/`currentRelationOrNull` are consulted. Builds the index once
     * `MIN_PROBES_BEFORE_BUILD` probes confirm the group is reused enough to amortize the
     * one-time build cost; `buildAttempted` latches the decision - including an
     * outright-ineligible verdict from the first probe, since `isEligible` only depends on
     * fixed, per-group state - so later probes never re-evaluate it.
     *
     * An empty probe (no buffered match at all for this streamed row) carries no information
     * about the group and must never latch `buildAttempted`: whole-stage codegen calls this
     * unconditionally for every streamed row, including non-matching ones, so latching here
     * would poison the next, unrelated group that reuses this same `Session` before a group
     * boundary resets it.
     *
     * `numIndexedMetric`/`numFallbackMetric` only count groups whose build was actually
     * attempted or declined, not every group above `threshold`, so a group that never
     * reaches the probe threshold leaves both silent.
     *
     * Whole-stage codegen calls this unconditionally for every streamed row, including ones
     * that probe no group at all; the interpreted path short-circuits on an empty buffered
     * group instead (see `OneSideOuterIterator`/`SortMergeJoinEvaluatorFactory`). Since an
     * empty probe is a no-op here regardless, `probeCount` progression stays identical between
     * the two paths for the same query.
     */
    def onProbe(matches: ExternalAppendOnlyUnsafeRowArray): Unit = {
      if (buildAttempted || matches.length == 0) {
        return
      }
      if (probeCount == 0 && !spec.isEligible(matches)) {
        declineBuild(matches)
        return
      }
      probeCount += 1
      if (probeCount >= MIN_PROBES_BEFORE_BUILD) {
        currentHandle = build(matches, spec, this, onBuildError(matches))
        if (currentHandle != null) {
          buildAttempted = true
          if (numIndexedMetric != null) numIndexedMetric += 1
        } else {
          declineBuild(matches)
        }
      }
    }

    /**
     * Latches `buildAttempted` so neither this probe's caller nor a later one re-evaluates
     * the decision for the rest of this group, and records the fallback - unless the group's
     * row count alone already ruled it out, which `onProbe`'s callers treat as never having
     * been a candidate rather than a declined build.
     */
    private def declineBuild(matches: ExternalAppendOnlyUnsafeRowArray): Unit = {
      buildAttempted = true
      if (!spec.rowCountRulesOut(matches)) {
        if (numFallbackMetric != null) numFallbackMetric += 1
        logDebug(log"range index fallback for a buffered group of " +
          log"${MDC(NUM_ROWS, matches.length)} rows " +
          log"(threshold=${MDC(THRESHOLD, spec.threshold)}); using a linear scan instead")
      }
    }

    /** Buffered-side rows matching `streamedRow`, using a per-group range index when built. */
    def candidates(
        matches: ExternalAppendOnlyUnsafeRowArray,
        streamedRow: InternalRow): Iterator[InternalRow] = {
      if (beginProbe(matches) != null) {
        currentHandle.candidates(streamedRow)
      } else {
        matches.generateIterator()
      }
    }

    /**
     * Runs `onProbe`, then returns the current group's materialized index for the caller to
     * probe directly, or `null` if none is built (below threshold, over budget, spilled, or
     * evicted under memory pressure), in which case the caller falls back to
     * `matches.generateIterator()`. Marks the probe in-flight before returning, so a
     * TaskMemoryManager spill arriving while the caller reads candidates is deferred via
     * `pendingSpill` until `finishProbe` is called.
     *
     * A caller that starts a new probe without ever finishing the previous one (e.g. the
     * interpreted path reusing the same group across consecutive streamed rows) has that
     * stale probe finished here first: `finishProbe` may itself execute a spill that was
     * pending behind it and evict `currentHandle`. An empty probe is always inert and
     * returns `null` immediately, before `onProbe` is even consulted, so it can never return
     * a stale handle left over from a prior, different probe that happened to still be
     * marked in-flight.
     */
    def beginProbe(matches: ExternalAppendOnlyUnsafeRowArray): RangeRelation = {
      if (probing) finishProbe()
      if (matches.isEmpty) {
        null
      } else {
        onProbe(matches)
        if (currentHandle == null) {
          null
        } else {
          probing = true
          currentHandle.relation
        }
      }
    }

    /**
     * Marks the completion of a candidate probe for the current streamed row early, e.g. when
     * an operator like `LeftSemi` finds a match and breaks out without draining the iterator,
     * or at the end of a whole-stage-codegen probe loop. Reclaims the index immediately if a
     * spill request arrived while the probe was in-flight. A safe no-op when no probe was
     * ever started (`probing` already false).
     */
    def finishProbe(): Unit = {
      probing = false
      if (pendingSpill && currentHandle != null) {
        pendingSpill = false
        doReleaseForSpill()
      }
    }

    /**
     * The current group's materialized index, or `null` before it's built, after it falls
     * back to a linear scan, or once it's evicted under memory pressure. Callers must call
     * `onProbe` (directly, or via `beginProbe`/`candidates`) first; this accessor itself has
     * no side effect.
     */
    def currentRelationOrNull: RangeRelation =
      if (currentHandle != null) currentHandle.relation else null

    def resetGroup(): Unit = {
      probing = false
      pendingSpill = false
      if (currentHandle != null) {
        release(currentHandle, this)
        currentHandle = null
      }
      probeCount = 0
      buildAttempted = false
    }

    /**
     * Releases the current group's index on a TaskMemoryManager spill request, falling back to
     * a linear scan for the rest of the group; counted in `numFallbackMetric` like any other
     * fallback.
     *
     * Declines (returns 0) while a probe is still in-flight (`probing`), since the relation's
     * backing arrays stay heap-reachable until then; sets `pendingSpill` instead, to reclaim
     * the index as soon as the in-flight probe completes.
     */
    private def releaseForSpill(): Long = {
      if (currentHandle == null) {
        0L
      } else if (probing) {
        pendingSpill = true
        logDebug(log"spill declined for a buffered group's range index: a candidate " +
          log"iterator is still in-flight; reclaiming once it completes")
        0L
      } else {
        pendingSpill = false
        doReleaseForSpill()
      }
    }

    private def doReleaseForSpill(): Long = {
      if (currentHandle != null) {
        val bytes = currentHandle.allocatedBytes
        release(currentHandle, this)
        currentHandle = null
        // Don't retry the build for the rest of this group: the memory just freed is exactly
        // what a retry would need to re-acquire, and retrying would just spill again.
        buildAttempted = true
        if (numFallbackMetric != null) numFallbackMetric += 1
        logDebug(log"range index of ${MDC(NUM_BYTES, bytes)} bytes evicted under memory " +
          log"pressure for a buffered group; falling back to a linear scan for its " +
          log"remaining probes")
        bytes
      } else {
        0L
      }
    }
  }

  private[joins] object Session {

    /**
     * The one `TaskContext.get()` lookup for a `Session`: both call sites that mint one
     * (`SortMergeJoinEvaluatorFactory` and whole-stage codegen) only ever do so from within
     * a running task, so a missing `TaskContext` here means a caller is being misused, not
     * a condition to degrade gracefully for - hence `require` instead of a null-safe
     * fallback.
     */
    def apply(
        spec: Spec,
        numIndexedMetric: SQLMetric = null,
        numFallbackMetric: SQLMetric = null,
        numErrorMetric: SQLMetric = null): Session = {
      val taskContext = TaskContext.get()
      require(taskContext != null,
        "RangeGroupProbe.Session must be constructed within an active Spark task")
      new Session(taskContext, spec, numIndexedMetric, numFallbackMetric, numErrorMetric)
    }
  }
}
