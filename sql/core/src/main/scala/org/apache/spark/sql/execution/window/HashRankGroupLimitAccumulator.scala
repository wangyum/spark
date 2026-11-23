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

import java.util.Arrays

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.TaskContext
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Ascending, Attribute, BoundReference,
  DenseRank, Expression, GenericInternalRow, NullsFirst, SortOrder, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateOrdering
import org.apache.spark.sql.execution.{UnsafeExternalRowSorter, UnsafeFixedWidthAggregationMap}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.{LongType, StructField, StructType}
import org.apache.spark.unsafe.Platform

/**
 * One task's worth of state for the hash-based `RANK()`/`DENSE_RANK()` top-`limit` accumulation
 * described on [[WindowGroupLimitExec.isHashEligible]]. Kept as a separate implementation from
 * [[HashRowNumberGroupLimitAccumulator]] rather than generalizing that one -- `ROW_NUMBER() <=
 * limit` only ever keeps exactly `limit` *rows* (ties broken arbitrarily), while `RANK()`/
 * `DENSE_RANK() <= limit` must keep *every* row tied at any of the qualifying distinct order-key
 * values, which can vastly outnumber `limit`. Trino's own TopN implementation makes the same
 * split (a plain row-count builder for `row_number()`, a peer-group-aware one for `rank()`/
 * `dense_rank()`) rather than paying tie-tracking overhead on the simpler, more common path.
 *
 * Usage: call [[consumeRow]] once per input row (order doesn't matter), then call [[finish]]
 * exactly once to get the output rows.
 *
 * == Why `RANK()` and `DENSE_RANK()` need different admission math, not just different output
 * numbering ==
 *
 * It's tempting to think both functions just keep "the `limit` smallest distinct order-key
 * values" and differ only in how the final number is computed downstream (by the real
 * `WindowExec` this operator merely pre-filters for -- see [[WindowGroupLimitExec]]'s class doc).
 * That's true for `DENSE_RANK` but not for `RANK`: `RANK`'s value is `1 +`
 * (count of rows strictly better than it), so a value's eligibility depends on the *row counts*
 * of better tie-groups, not just how many distinct groups precede it. Example: group A has 3 tied
 * rows, group B has 1; with `limit = 2`, `DENSE_RANK() <= 2` keeps both A and B (dense ranks 1
 * and 2), but `RANK() <= 2` keeps only A (`RANK`s are 1 and 4). Treating them identically would
 * silently over-include rows for `RANK()`.
 *
 * == Data structure ==
 *
 * Per partition key, a [[UnsafeFixedWidthAggregationMap]] buffer holds up to `limit` slots, kept
 * sorted best-to-worst, each storing a distinct order-key value plus the number of rows seen for
 * it so far (`rowCount`) -- *not* the rows themselves. A trailing `slotCount` field tracks how
 * many slots are populated, and a trailing `headAddress` tracks the head of a single, per-key,
 * arena-threaded singly-linked list ([[UnsafeRowArena.appendLinked]]) holding every candidate row
 * ever admitted for that key, regardless of which slot its value maps to.
 *
 * For a new distinct value `v` arriving at sorted position `pos`, define its "preceding weight"
 * as the sum, over slots `0 until pos`, of each slot's weight -- `rowCount` for `RANK`, or a flat
 * `1` per slot for `DENSE_RANK` (which only cares about distinct-group position, not row counts).
 * `v` is admitted iff preceding weight `< limit`: this is exactly `RANK`/`DENSE_RANK() <= limit`'s
 * admission test for an as-yet-unseen value, and *rejection* is permanent -- preceding weight for
 * a fixed `v` can only grow as more rows/values arrive, so a value rejected once can never
 * subsequently qualify (letting [[consumeRow]] discard it immediately, at zero `rowArena` cost).
 *
 * *Admission*, in contrast, is not permanent for `RANK`: growing an earlier slot's row count --
 * via a later tie, or via a brand-new slot inserted ahead of it -- raises every later slot's
 * preceding weight, which can push an already-admitted slot past `limit` with no new distinct
 * value ever arriving to trigger re-evaluation. [[consumeRow]] handles this with
 * [[revalidateTrailingSlots]], called after either kind of weight increase: because weights are
 * positive and slots stay sorted, once one slot's preceding weight reaches `limit`, every slot
 * after it does too, so finding the first invalidated position and truncating `slotCount` there
 * is sufficient -- never more than one scan, and a no-op for `DENSE_RANK`, whose flat per-slot
 * weight of 1 cannot change.
 *
 * Every row matching an admitted value (whether newly admitted or an existing tie) is appended to
 * the per-key candidate list. A row's own slot can later be evicted by a better value arriving;
 * its already-appended candidate-list entries simply become dead `rowArena` space (never
 * individually reclaimed, like every other append in [[UnsafeRowArena]]) until [[finish]] filters
 * the whole list against the *final* slot contents.
 *
 * Falls back to sorting exactly like [[HashRowNumberGroupLimitAccumulator]] (same three triggers:
 * the map or the arena running out of memory, or the periodic compaction-ratio efficiency check)
 * -- draining through the real [[RankLimitIterator]]/[[DenseRankLimitIterator]] (picked by
 * `isDenseRank`) instead of [[SimpleLimitIterator]], since the fallback's sorted stream needs the
 * same `RANK`/`DENSE_RANK`-aware cutoff the hash path implements.
 */
class HashRankGroupLimitAccumulator(
    protected val partitionSpec: Seq[Expression],
    protected val orderSpec: Seq[SortOrder],
    rankLikeFunction: Expression,
    protected val childOutput: Seq[Attribute],
    numOutputRows: SQLMetric,
    peakMemory: SQLMetric,
    spillSize: SQLMetric,
    protected val numTasksFallbackOOM: SQLMetric,
    protected val numTasksFallbackPoorCompaction: SQLMetric,
    protected val minCompaction: Double = 1.05,
    minRowsBetweenCompactionChecks: Long = 100000L,
    protected val enableRadixSort: Boolean = true,
    limit: Int = 1,
    protected val mode: WindowGroupLimitMode = Partial) extends HashGroupLimitAccumulator {

  private val isDenseRank = rankLikeFunction.isInstanceOf[DenseRank]
  private val numOrderCols = orderSpec.length

  // Field width of one slot: one field per order column, plus a trailing `rowCount` field.
  private val slotWidth = numOrderCols + 1

  protected def slotOrderOrdinal(slot: Int, col: Int): Int = slot * slotWidth + col
  private def slotRowCountOrdinal(slot: Int): Int = slot * slotWidth + numOrderCols
  private val slotCountOrdinal: Int = limit * slotWidth
  private val headAddressOrdinal: Int = slotCountOrdinal + 1
  private val hasEvictionsOrdinal: Int = headAddressOrdinal + 1
  private val lastSlotOrdinal: Int = hasEvictionsOrdinal + 1

  private val bufferSchema = StructType(
    (0 until limit).flatMap { slot =>
      orderSpec.zipWithIndex.map { case (order, i) =>
        StructField(s"o${slot}_$i", order.child.dataType, order.child.nullable)
      } :+ StructField(s"rowCount_$slot", LongType, nullable = false)
    }.toArray :+ StructField("slotCount", LongType, nullable = false) :+
      StructField("headAddress", LongType, nullable = false) :+
      StructField("hasEvictions", LongType, nullable = false) :+
      StructField("lastSlot", LongType, nullable = false))

  private val groupingKeySchema = StructType(partitionSpec.zipWithIndex.map { case (e, i) =>
    StructField(s"k$i", e.dataType, e.nullable)
  }.toArray)

  // slotCount = 0 and headAddress = NO_NEXT mark "key inserted, but no candidate row admitted
  // yet" -- either genuinely just-inserted, or left behind by a row whose rowArena.appendLinked
  // failed (see consumeRow): in both cases finish() and buildFallbackSorter() have nothing to
  // drain for this key.
  private val emptyBuffer: InternalRow = {
    val values = new Array[Any](lastSlotOrdinal + 1)
    values(slotCountOrdinal) = 0L
    values(headAddressOrdinal) = UnsafeRowArena.NO_NEXT
    values(hasEvictionsOrdinal) = 0L
    values(lastSlotOrdinal) = 0L
    UnsafeProjection.create(bufferSchema).apply(new GenericInternalRow(values))
  }

  private val groupingProjection = UnsafeProjection.create(partitionSpec, childOutput)
  private val orderKeyProjection = UnsafeProjection.create(orderSpec.map(_.child), childOutput)

  // Compares two order-key-shaped rows (numOrderCols fields at ordinals 0 until numOrderCols).
  private val boundOrdering =
    GenerateOrdering.generate(orderSpec.zipWithIndex.map { case (order, i) =>
      order.copy(child = BoundReference(i, order.child.dataType, order.child.nullable))
    })

  // Reusable scratch rows for extracting a slot's order-key fields (at a slot-dependent ordinal
  // offset inside the wide per-key buffer) into the same 0-based ordinal shape orderKeyProjection
  // produces, so boundOrdering can compare them.
  private def newOrderKeyScratchRow(): UnsafeRow = {
    val row = new UnsafeRow(numOrderCols)
    val widthBytes = UnsafeRow.calculateBitSetWidthInBytes(numOrderCols) + 8 * numOrderCols
    row.pointTo(new Array[Byte](widthBytes), widthBytes)
    row
  }
  private val scratchA = newOrderKeyScratchRow()

  private def extractSlotInto(buffer: UnsafeRow, slot: Int, dest: UnsafeRow): Unit = {
    var i = 0
    while (i < numOrderCols) {
      val ord = slotOrderOrdinal(slot, i)
      if (buffer.isNullAt(ord)) dest.setNullAt(i) else dest.setLong(i, buffer.getLong(ord))
      i += 1
    }
  }

  private def writeSlotFrom(buffer: UnsafeRow, slot: Int, orderKey: UnsafeRow): Unit = {
    var i = 0
    while (i < numOrderCols) {
      val ord = slotOrderOrdinal(slot, i)
      if (orderKey.isNullAt(i)) buffer.setNullAt(ord) else buffer.setLong(ord, orderKey.getLong(i))
      i += 1
    }
  }

  /**
   * Copies slot `from`'s order-key fields, and for `RANK` its rowCount, into slot `to`. Skips the
   * rowCount copy for `DENSE_RANK`, whose flat per-slot weight of 1 (see [[slotWeight]]) never
   * reads it -- this runs once per slot shifted on every [[insertSlotAt]] call, so on a nearly-full
   * array (the common case once `limit` distinct values have arrived) that's an otherwise wasted
   * field access for up to `limit` slots per insertion.
   */
  private def copySlot(buffer: UnsafeRow, from: Int, to: Int): Unit = {
    var i = 0
    while (i < numOrderCols) {
      val fromOrd = slotOrderOrdinal(from, i)
      val toOrd = slotOrderOrdinal(to, i)
      if (buffer.isNullAt(fromOrd)) buffer.setNullAt(toOrd) else {
        buffer.setLong(toOrd, buffer.getLong(fromOrd))
      }
      i += 1
    }
    if (!isDenseRank) {
      buffer.setLong(slotRowCountOrdinal(to), buffer.getLong(slotRowCountOrdinal(from)))
    }
  }

  protected val singleColTypeTag: Int =
    if (numOrderCols == 1) {
      HashGroupLimitAccumulator.singleColTypeTag(orderSpec.head.child.dataType)
    } else {
      0
    }

  protected val isSingleColAscending = numOrderCols == 1 && orderSpec.head.direction == Ascending
  protected val isSingleColNullsFirst =
    numOrderCols == 1 && orderSpec.head.nullOrdering == NullsFirst
  protected val isSingleColNullable = numOrderCols == 1 && orderSpec.head.child.nullable
  protected val bitSetWidthInBytes =
    UnsafeRow.calculateBitSetWidthInBytes(bufferSchema.length)
  private val slotCountByteOffset = bitSetWidthInBytes + slotCountOrdinal * 8L
  private val lastSlotByteOffset = bitSetWidthInBytes + lastSlotOrdinal * 8L
  private val headAddressByteOffset = bitSetWidthInBytes + headAddressOrdinal * 8L

  /** `< 0` if `orderKey` is strictly better (should rank earlier) than slot `slot`'s value. */
  private def compareToSlot(orderKey: UnsafeRow, buffer: UnsafeRow, slot: Int): Int = {
    if (singleColTypeTag != 0) {
      compareSlotSingle(orderKey.getLong(0), orderKey.isNullAt(0), buffer, slot)
    } else {
      extractSlotInto(buffer, slot, scratchA)
      boundOrdering.compare(orderKey, scratchA)
    }
  }

  private def binarySearchSlotSingle(
      baseObj: AnyRef, baseOffset: Long, kVal: Long, kNull: Boolean, slotCount: Int): Int = {
    var lo = 0
    var hi = slotCount - 1
    while (lo <= hi) {
      val mid = (lo + hi) >>> 1
      val cmp = compareSlotSingle(kVal, kNull, baseObj, baseOffset, mid)
      if (cmp > 0) {
        lo = mid + 1
      } else if (cmp < 0) {
        hi = mid - 1
      } else {
        return mid
      }
    }
    -(lo + 1)
  }

  private def binarySearchSlotSingle(
      buffer: UnsafeRow, kVal: Long, kNull: Boolean, slotCount: Int): Int = {
    binarySearchSlotSingle(buffer.getBaseObject, buffer.getBaseOffset, kVal, kNull, slotCount)
  }

  private def insertSlotAtSingle(
      buffer: UnsafeRow, pos: Int, kVal: Long, kNull: Boolean, slotCount: Int): Unit = {
    if (slotCount == limit) {
      buffer.setLong(hasEvictionsOrdinal, 1L)
    }
    val lastIndex = math.min(slotCount, limit - 1)
    var i = lastIndex
    while (i > pos) {
      copySlot(buffer, i - 1, i)
      i -= 1
    }
    val ord = slotOrderOrdinal(pos, 0)
    if (kNull) buffer.setNullAt(ord) else buffer.setLong(ord, kVal)
    buffer.setLong(slotRowCountOrdinal(pos), 1L)
  }

  /**
   * Binary-searches `buffer`'s `0 until slotCount` sorted, best-to-worst slot values (see the
   * class doc's "Data structure" section) for where `orderKey` belongs: returns the slot index
   * `>= 0` if `orderKey` matches an already-kept slot, or `-(insertionPos + 1)` if not, where
   * `insertionPos` is the position `orderKey` should be inserted into.
   */
  private def binarySearchSlot(buffer: UnsafeRow, orderKey: UnsafeRow, slotCount: Int): Int = {
    var lo = 0
    var hi = slotCount - 1
    while (lo <= hi) {
      val mid = (lo + hi) >>> 1
      val cmp = compareToSlot(orderKey, buffer, mid)
      if (cmp > 0) {
        lo = mid + 1
      } else if (cmp < 0) {
        hi = mid - 1
      } else {
        return mid
      }
    }
    -(lo + 1)
  }

  /**
   * Binary-searches `slotValues` -- one [[RankKeyGroup]]'s final, best-to-worst sorted order-key
   * rows, captured by [[captureKeyGroupsFromMap]] -- for `orderKey`, used only by
   * [[bucketCandidates]]'s output-time bucketing pass. Deliberately a fresh, simpler
   * implementation rather than a literal reuse of [[binarySearchSlot]]/[[binarySearchSlotSingle]]:
   * those two read a slot's value out of the *live*, wide, per-key aggregation buffer via ordinal
   * arithmetic (`slotOrderOrdinal`, `bitSetWidthInBytes`), a structure that no longer exists once
   * `finishAccumulator` has called `map.free()` -- `slotValues` here is instead a plain array of
   * independently-captured order-key rows. Always goes through [[boundOrdering]] -- not the
   * single-column fast path those two methods special-case -- since this runs once per candidate
   * per key during output, not once per input row, so the fast path's extra complexity isn't
   * worth it here. Unlike [[binarySearchSlot]], a non-match needs no insertion position (there is
   * nothing to insert into a read-only, already-finalized array), so this simply returns `-1`: the
   * candidate's value was admitted at some point but was later evicted from the final
   * `0 until slotCount` slots, and is correctly dropped (see the class doc's "preceding weight"
   * argument for why a value's final slot membership, not its admission history, is the ground
   * truth).
   */
  private def findSlot(slotValues: Array[UnsafeRow], orderKey: UnsafeRow): Int = {
    var lo = 0
    var hi = slotValues.length - 1
    while (lo <= hi) {
      val mid = (lo + hi) >>> 1
      val cmp = boundOrdering.compare(orderKey, slotValues(mid))
      if (cmp > 0) {
        lo = mid + 1
      } else if (cmp < 0) {
        hi = mid - 1
      } else {
        return mid
      }
    }
    -1
  }

  /**
   * Each slot's weight, used only by [[sumWeights]]/[[revalidateTrailingSlots]]'s RANK-only
   * admission/revalidation math -- both already skip calling this for `DENSE_RANK`, whose flat
   * per-slot weight of 1 (only position, not row count, matters -- see the class doc) never needs
   * it.
   */
  private def slotWeight(buffer: UnsafeRow, slot: Int): Long =
    buffer.getLong(slotRowCountOrdinal(slot))

  /**
   * Sum of slots `0 until until`'s weights -- `DENSE_RANK`'s flat per-slot weight of 1 makes this
   * trivially `until` itself, without reading a single slot.
   */
  private def sumWeights(buffer: UnsafeRow, until: Int): Long = {
    if (isDenseRank) return until.toLong
    var sum = 0L
    var i = 0
    while (i < until) {
      sum += slotWeight(buffer, i)
      i += 1
    }
    sum
  }

  /**
   * After slot `fromSlot`'s weight increases -- either a tie bumped its row count, or a brand-new
   * slot was just inserted there, shifting every later slot's preceding weight up by the new
   * slot's own weight -- a slot already admitted *after* `fromSlot` can become invalid: `RANK`'s
   * weight is a slot's row count, so either event can raise a later slot's preceding weight past
   * `limit`, something the one-time admission test in [[consumeRow]] (run only when a value is
   * first seen) never re-checks. By the same weight-monotonicity argument the class doc already
   * relies on, once one slot's preceding weight reaches `limit`, every slot after it does too, so
   * finding the first invalidated position and truncating `slotCount` there is sufficient --
   * `nextResultRow` already filters candidates purely by the live `slotCount` at drain time,
   * so no arena bookkeeping is needed: an evicted slot's already-appended rows simply stop
   * matching anything once `finish()` runs. A no-op for `DENSE_RANK`, whose flat per-slot weight
   * of 1 never changes, and for a change at the already-last slot, which has nothing after it to
   * invalidate.
   */
  private def revalidateTrailingSlots(buffer: UnsafeRow, fromSlot: Int, slotCount: Int): Unit = {
    if (isDenseRank || fromSlot == slotCount - 1) return
    var i = fromSlot + 1
    // Accumulates the preceding weight incrementally rather than recomputing sumWeights(buffer, i)
    // from scratch every iteration: the latter made a scan over the full remaining range cost
    // O(slotCount) per iteration, i.e. O(slotCount^2) overall -- the common case for a RANK() query
    // with many genuine ties at a large `limit` (see SPARK-61804's TopKBenchmark "spread ties"
    // case), where this loop runs its full length on nearly every row.
    var precedingWeight = sumWeights(buffer, i)
    while (i < slotCount && precedingWeight < limit) {
      precedingWeight += slotWeight(buffer, i)
      i += 1
    }
    if (i < slotCount) {
      buffer.setLong(slotCountOrdinal, i)
      buffer.setLong(hasEvictionsOrdinal, 1L)
    }
  }

  /**
   * Inserts a brand-new distinct value at sorted position `pos`, shifting slots `[pos, lastIndex)`
   * right by one. If the slot array is already full (`slotCount == limit`), the current last slot
   * is dropped entirely rather than shifted, enforcing the `limit`-slot capacity bound; the
   * caller is responsible for additionally calling [[revalidateTrailingSlots]] afterward, since
   * shifting slots can also invalidate one that remains within the (possibly still-growing)
   * array, not only the one truncated by capacity -- see [[revalidateTrailingSlots]]'s doc.
   */
  private def insertSlotAt(
      buffer: UnsafeRow, pos: Int, orderKey: UnsafeRow, slotCount: Int): Unit = {
    if (slotCount == limit) {
      buffer.setLong(hasEvictionsOrdinal, 1L)
    }
    val lastIndex = math.min(slotCount, limit - 1)
    var i = lastIndex
    while (i > pos) {
      copySlot(buffer, i - 1, i)
      i -= 1
    }
    writeSlotFrom(buffer, pos, orderKey)
    // DENSE_RANK never reads rowCount (see slotWeight) -- skip initializing dead data.
    if (!isDenseRank) {
      buffer.setLong(slotRowCountOrdinal(pos), 1L)
    }
  }

  protected val taskMemoryManager = TaskContext.get().taskMemoryManager()

  private val map = new UnsafeFixedWidthAggregationMap(
    emptyBuffer,
    bufferSchema,
    groupingKeySchema,
    TaskContext.get(),
    1024 * 16,
    taskMemoryManager.pageSizeBytes,
    HashGroupLimitAccumulator.INITIAL_PAGE_SIZE_BYTES)

  // linked = true: every appended row carries a trailing "next" pointer, threading all of a key's
  // candidate rows into one singly-linked list headed by that key's headAddress buffer field.
  private var rowArena: UnsafeRowArena = new UnsafeRowArena(taskMemoryManager, linked = true)

  private val spillSizeBefore = TaskContext.get().taskMetrics().memoryBytesSpilled

  private var rowsConsumed: Long = 0L
  private var nextCompactionCheckAt: Long = minRowsBetweenCompactionChecks

  /**
   * Consumes one input row. Safe to call in any order; the hash path doesn't need sorted input.
   * Used by the interpreted path (see [[HashGroupLimitEvaluatorFactory.createEvaluator]]), which
   * has only a full `row` to work with -- computes `key`/`orderKey` itself via this accumulator's
   * own projections, then delegates to the four-argument overload below.
   */
  override def consumeRow(row: UnsafeRow): Unit = {
    if (fallbackDestination != null) {
      fallbackDestination.insertRow(row)
      return
    }
    val key = groupingProjection(row)
    consumeRow(row, key, key.hashCode(), orderKeyProjection(row))
  }

  override def consumeRow(
      row: UnsafeRow, key: UnsafeRow, keyHash: Int, orderKey: UnsafeRow): Unit = {
    val buffer = map.getAggregationBufferFromUnsafeRow(key, keyHash)
    if (buffer == null) {
      switchToFallback(row)
      return
    }
    val baseObj = buffer.getBaseObject
    val baseOffset = buffer.getBaseOffset
    val slotCount = Platform.getLong(baseObj, baseOffset + slotCountByteOffset).toInt
    val lastSlot = Platform.getLong(baseObj, baseOffset + lastSlotByteOffset).toInt
    val matchSlot =
      if (lastSlot < slotCount && compareToSlot(orderKey, buffer, lastSlot) == 0) {
        lastSlot
      } else {
        -1
      }
    if (matchSlot >= 0) {
      appendCandidate(row, buffer)
      if (fallbackDestination != null) return
      // DENSE_RANK never reads rowCount, and revalidateTrailingSlots is already a no-op for it
      // (see slotWeight) -- skip both for it entirely.
      if (!isDenseRank) {
        buffer.setLong(
          slotRowCountOrdinal(matchSlot), buffer.getLong(slotRowCountOrdinal(matchSlot)) + 1)
        revalidateTrailingSlots(buffer, matchSlot, slotCount)
      }
    } else {
      val idx = binarySearchSlot(buffer, orderKey, slotCount)
      if (idx >= 0) {
        val matched = idx
        Platform.putLong(baseObj, baseOffset + lastSlotByteOffset, matched)
        appendCandidate(row, buffer)
        if (fallbackDestination != null) return
        if (!isDenseRank) {
          buffer.setLong(
            slotRowCountOrdinal(matched), buffer.getLong(slotRowCountOrdinal(matched)) + 1)
          revalidateTrailingSlots(buffer, matched, slotCount)
        }
      } else {
        val pos = -idx - 1
        Platform.putLong(baseObj, baseOffset + lastSlotByteOffset, math.min(pos, limit - 1))
        if (sumWeights(buffer, pos) < limit) {
          appendCandidate(row, buffer)
          if (fallbackDestination != null) return
          insertSlotAt(buffer, pos, orderKey, slotCount)
          val newSlotCount = math.min(slotCount + 1, limit)
          buffer.setLong(slotCountOrdinal, newSlotCount)
          revalidateTrailingSlots(buffer, pos, newSlotCount)
        }
        // else: orderKey's true rank already exceeds limit and can only get worse from here (see
        // class doc) -- discarded without ever touching the arena.
      }
    }
    rowsConsumed += 1
    if (minRowsBetweenCompactionChecks > 0 && rowsConsumed >= nextCompactionCheckAt) {
      maybeBailOutForPoorEfficiency(rowsConsumed, map.getNumKeys())
      nextCompactionCheckAt = rowsConsumed + minRowsBetweenCompactionChecks
    }
  }

  override def consumeRow(
      row: UnsafeRow,
      key: UnsafeRow,
      keyHash: Int,
      orderKeyVal: Long,
      orderKeyIsNull: Boolean): Unit = {
    val buffer = map.getAggregationBufferFromUnsafeRow(key, keyHash)
    if (buffer == null) {
      switchToFallback(row)
      return
    }
    val baseObj = buffer.getBaseObject
    val baseOffset = buffer.getBaseOffset
    val slotCount = Platform.getLong(baseObj, baseOffset + slotCountByteOffset).toInt
    val lastSlot = Platform.getLong(baseObj, baseOffset + lastSlotByteOffset).toInt
    val matchSlot =
      if (lastSlot < slotCount &&
          compareSlotSingle(orderKeyVal, orderKeyIsNull, baseObj, baseOffset, lastSlot) == 0) {
        lastSlot
      } else {
        -1
      }
    if (matchSlot >= 0) {
      val prevHead = Platform.getLong(baseObj, baseOffset + headAddressByteOffset)
      val address = rowArena.appendLinked(row, prevHead)
      if (address == UnsafeRowArena.NO_NEXT) {
        switchToFallback(row)
        return
      }
      Platform.putLong(baseObj, baseOffset + headAddressByteOffset, address)
      if (!isDenseRank) {
        val cntOrd = slotRowCountOrdinal(matchSlot)
        val cntOffset = baseOffset + bitSetWidthInBytes + cntOrd * 8L
        Platform.putLong(baseObj, cntOffset, Platform.getLong(baseObj, cntOffset) + 1)
        revalidateTrailingSlots(buffer, matchSlot, slotCount)
      }
    } else {
      val idx = binarySearchSlotSingle(baseObj, baseOffset, orderKeyVal, orderKeyIsNull, slotCount)
      if (idx >= 0) {
        val matched = idx
        Platform.putLong(baseObj, baseOffset + lastSlotByteOffset, matched)
        val prevHead = Platform.getLong(baseObj, baseOffset + headAddressByteOffset)
        val address = rowArena.appendLinked(row, prevHead)
        if (address == UnsafeRowArena.NO_NEXT) {
          switchToFallback(row)
          return
        }
        Platform.putLong(baseObj, baseOffset + headAddressByteOffset, address)
        if (!isDenseRank) {
          val cntOrd = slotRowCountOrdinal(matched)
          val cntOffset = baseOffset + bitSetWidthInBytes + cntOrd * 8L
          Platform.putLong(baseObj, cntOffset, Platform.getLong(baseObj, cntOffset) + 1)
          revalidateTrailingSlots(buffer, matched, slotCount)
        }
      } else {
        val pos = -idx - 1
        Platform.putLong(baseObj, baseOffset + lastSlotByteOffset, math.min(pos, limit - 1))
        if (sumWeights(buffer, pos) < limit) {
          val prevHead = Platform.getLong(baseObj, baseOffset + headAddressByteOffset)
          val address = rowArena.appendLinked(row, prevHead)
          if (address == UnsafeRowArena.NO_NEXT) {
            switchToFallback(row)
            return
          }
          Platform.putLong(baseObj, baseOffset + headAddressByteOffset, address)
          insertSlotAtSingle(buffer, pos, orderKeyVal, orderKeyIsNull, slotCount)
          val newSlotCount = math.min(slotCount + 1, limit)
          Platform.putLong(baseObj, baseOffset + slotCountByteOffset, newSlotCount)
          revalidateTrailingSlots(buffer, pos, newSlotCount)
        }
      }
    }
    rowsConsumed += 1
    if (minRowsBetweenCompactionChecks > 0 && rowsConsumed >= nextCompactionCheckAt) {
      maybeBailOutForPoorEfficiency(rowsConsumed, map.getNumKeys())
      nextCompactionCheckAt = rowsConsumed + minRowsBetweenCompactionChecks
    }
  }

  /**
   * Prepends `row` to `buffer`'s key's candidate list in `rowArena`. Appends *before* touching
   * `buffer`: if `rowArena.appendLinked` returns [[UnsafeRowArena.NO_NEXT]], `buffer` must be left
   * exactly as it was, since [[switchToFallback]] -- reached right after -- drains the map's
   * current, still-consistent state as part of its fallback seed set. Falls back on either of
   * `rowArena.appendLinked`'s two failure modes, same as [[HashRowNumberGroupLimitAccumulator]].
   */
  private def appendCandidate(row: UnsafeRow, buffer: UnsafeRow): Unit = {
    val prevHead = buffer.getLong(headAddressOrdinal)
    val address = rowArena.appendLinked(row, prevHead)
    if (address == UnsafeRowArena.NO_NEXT) {
      switchToFallback(row)
      return
    }
    buffer.setLong(headAddressOrdinal, address)
  }

  private var fallbackIter: Iterator[InternalRow] = _
  private var uncommittedOutputRows: Int = 0

  /**
   * One partition key's captured slots, built by [[captureKeyGroupsFromMap]] during Phase 1 of
   * the non-fallback drain (see that method's doc). `slotValues` holds, for each of that key's
   * `0 until slotCount` populated slots, that slot's order-key row -- already in best-to-worst
   * order, the live buffer's own invariant, so unlike
   * [[HashRowNumberGroupLimitAccumulator.RowNumberKeyGroup]]'s arbitrary heap order, no per-group
   * re-sort is needed here. `headAddress` is the head of this key's *full* candidate linked list
   * in `rowArena` -- every row ever admitted for this key, vastly outnumbering `slotCount` in the
   * common tie-heavy case (see the class doc) -- bucketed into final slot order by
   * [[bucketCandidates]] the first time [[nextResultRow]] visits this group. Deliberately omits
   * each slot's `rowCount`: that field only matters to the admission/revalidation math that
   * already ran during [[consumeRow]] (see [[slotWeight]]/[[revalidateTrailingSlots]]) and has
   * nothing left to do at replay time -- [[findSlot]] only ever needs a slot's order-key value.
   */
  private final class RankKeyGroup(
      val partitionKey: UnsafeRow,
      val slotCount: Int,
      val slotValues: Array[UnsafeRow],
      val headAddress: Long)

  // Set by Phase 1 (captureKeyGroupsFromMap) and Phase 2 (the Arrays.sort call in
  // finishAccumulator's `case null` branch) below; consumed by Phase 3 (nextResultRow).
  private var keyGroups: Array[RankKeyGroup] = _
  private var groupIdx: Int = 0
  // Per-key bucketing scratch: groupBucketed = false means the current keyGroups(groupIdx) hasn't
  // been bucketed yet, built lazily by bucketCandidates the first time nextResultRow visits a new
  // group (so a key this iterator never reaches never pays the bucketing cost). Once bucketed,
  // currentAddress walks the single combined, slot-ordered list bucketCandidates rewired in place
  // (see its doc) -- NO_NEXT means the current group is exhausted.
  private var groupBucketed: Boolean = false
  private var currentAddress: Long = UnsafeRowArena.NO_NEXT

  // Reused across every group's Phase 3 bucketing walk to read a candidate row's bytes out of
  // rowArena -- a plain childOutput-shaped row, unlike extractSlotInto/scratchA, which only know
  // how to read the live aggregation buffer's wide per-key slot layout and so cannot be reused
  // for a row pulled out of the arena.
  private val candidateScratchRow = new UnsafeRow(childOutput.length)

  /**
   * Phase 1 of the non-fallback drain: makes the single destructive pass `map.iterator()` allows,
   * eagerly copying out each key's small metadata -- its partition key, and each of its
   * `0 until slotCount` populated slots' order-key value (via [[extractSlotInto]], into a *fresh*
   * [[newOrderKeyScratchRow]] per slot -- never one of the class's reused scratch fields, which
   * would make every captured slot alias the same buffer and silently compare equal) -- into an
   * ordinary JVM-heap array. Deliberately does *not* walk the candidate linked list here: a key's
   * candidate count can vastly outnumber `slotCount` (see the class doc), so materializing it now
   * rather than lazily per-key in Phase 3 would defeat the point of keeping `rowArena` alive
   * across this drain. By the time this runs (the non-fallback `case null` branch), every
   * remaining key has `slotCount >= 1` (see the class doc's admission argument: a key's very
   * first row is always admitted, and a failed `rowArena.appendLinked` for it would have already
   * triggered `switchToFallback` for the whole accumulator) -- so every captured group here always
   * has at least one slot, though nothing below depends on that not being the case.
   *
   * `mapIter.getKey` is a view into the iterator's own reused buffer, and must be `.copy()`-ed
   * before being stored here -- exactly like [[drainCandidatesAndFreeStructures]] already does --
   * since the very next `mapIter.next()` call overwrites it in place.
   */
  private def captureKeyGroupsFromMap(): Array[RankKeyGroup] = {
    val groups = new ArrayBuffer[RankKeyGroup](map.getNumKeys())
    val mapIter = map.iterator()
    while (mapIter.next()) {
      val buffer = mapIter.getValue
      val slotCount = buffer.getLong(slotCountOrdinal).toInt
      val slotValues = new Array[UnsafeRow](slotCount)
      var slot = 0
      while (slot < slotCount) {
        val orderKey = newOrderKeyScratchRow()
        extractSlotInto(buffer, slot, orderKey)
        slotValues(slot) = orderKey
        slot += 1
      }
      val headAddress = buffer.getLong(headAddressOrdinal)
      groups += new RankKeyGroup(mapIter.getKey.copy(), slotCount, slotValues, headAddress)
    }
    groups.toArray
  }

  /**
   * Phase 3's per-key bucketing pass, run by [[nextResultRow]] the first time it advances onto a
   * new `group`: walks `group`'s *entire* candidate linked list exactly once (not once per slot,
   * which would make a key's total cost `O(candidates * slotCount)` instead of
   * `O(candidates + slotCount log slotCount)`), binary-searching ([[findSlot]]) each candidate's
   * order key against `group.slotValues` to find which final slot (if any) it belongs to. A
   * candidate whose value isn't found in `group.slotValues` was admitted at some point but had
   * its slot evicted later (see the class doc's "preceding weight" argument for why dropping it is
   * correct) -- unconditionally, regardless of whether this key ever actually had an eviction,
   * unlike the old `hasEvictions`-gated filter this replaces: a key with `hasEvictions = false`
   * still has its candidates in arbitrary insertion order and must be bucketed into slot order
   * exactly like a key with evictions, since the downstream `Sort` this plan removes used to be
   * the thing imposing that order.
   *
   * Deliberately does *not* copy matching addresses out into a `slotCount`-sized array of
   * growable buffers: a key's candidate count (bounded only by how many rows tie on an admitted
   * order-key value, see the class doc) can vastly exceed `slotCount` under tie-heavy skew, so
   * such a buffer would be an unbounded, JVM-heap allocation invisible to `TaskMemoryManager` --
   * exactly the structure `rowArena` itself exists to avoid (see [[UnsafeRowArena]]'s own class
   * doc). Instead this re-threads the candidates' existing `rowArena`-resident "next" pointers
   * in place ([[UnsafeRowArena.setNext]]) into `group.slotCount` per-slot sub-lists, then splices
   * those sub-lists together into one combined, slot-ordered list -- bounding the extra heap this
   * pass allocates to two `slotCount`-sized (<= `windowGroupLimitHashPushdownMaxLimit`, default
   * 100) primitive `Long` arrays, independent of candidate count. Rewriting in place is safe here
   * specifically because Phase 3 runs only after every `consumeRow`/`appendLinked` call for the
   * whole task has already happened (`finishAccumulator`'s `case null` branch has already run) --
   * `rowArena.grow()` cannot fire anymore to reallocate the page these addresses point into.
   *
   * Returns the head address of the combined list (or [[UnsafeRowArena.NO_NEXT]] if empty), not a
   * bucket structure -- [[nextResultRow]] walks it exactly like any other `rowArena` chain.
   */
  private def bucketCandidates(group: RankKeyGroup): Long = {
    val bucketHeads = new Array[Long](group.slotCount)
    val bucketTails = new Array[Long](group.slotCount)
    Arrays.fill(bucketHeads, UnsafeRowArena.NO_NEXT)
    var address = group.headAddress
    while (address != UnsafeRowArena.NO_NEXT) {
      // getRowAndNext reads this candidate's *original* next pointer before the setNext calls
      // below (for a matching slot) ever overwrite it -- a plain getNext after rewriting would
      // read the just-written new link instead of the original chain's next node.
      val nextOriginal = rowArena.getRowAndNext(address, candidateScratchRow)
      val orderKey = orderKeyProjection(candidateScratchRow)
      val slot = findSlot(group.slotValues, orderKey)
      if (slot >= 0) {
        if (bucketHeads(slot) == UnsafeRowArena.NO_NEXT) {
          bucketHeads(slot) = address
        } else {
          rowArena.setNext(bucketTails(slot), address)
        }
        bucketTails(slot) = address
      }
      address = nextOriginal
    }
    // Splice the (possibly sparse -- a slot can end up with zero surviving candidates if every
    // row tied on its value was later evicted) non-empty per-slot sub-lists together in slot
    // order, terminating the final one.
    var combinedHead = UnsafeRowArena.NO_NEXT
    var lastTail = UnsafeRowArena.NO_NEXT
    var slot = 0
    while (slot < group.slotCount) {
      if (bucketHeads(slot) != UnsafeRowArena.NO_NEXT) {
        if (lastTail == UnsafeRowArena.NO_NEXT) {
          combinedHead = bucketHeads(slot)
        } else {
          rowArena.setNext(lastTail, bucketHeads(slot))
        }
        lastTail = bucketTails(slot)
      }
      slot += 1
    }
    if (lastTail != UnsafeRowArena.NO_NEXT) {
      rowArena.setNext(lastTail, UnsafeRowArena.NO_NEXT)
    }
    combinedHead
  }

  override def finishAccumulator(): Unit = {
    fallbackDestination match {
      case SorterFallbackDestination(sorter) =>
        peakMemory.set(math.max(peakMemory.value, sorter.getPeakMemoryUsage))
        spillSize.set(TaskContext.get().taskMetrics().memoryBytesSpilled - spillSizeBefore)
        val sortedIter = sorter.sort()
        fallbackIter = if (mode == Final) {
          sortedIter
        } else {
          val limitFunc = (iter: Iterator[InternalRow]) =>
            if (isDenseRank) {
              DenseRankLimitIterator(childOutput, iter, orderSpec, limit, numOutputRows)
            } else {
              RankLimitIterator(childOutput, iter, orderSpec, limit, numOutputRows)
            }
          if (partitionSpec.isEmpty) {
            limitFunc(sortedIter)
          } else {
            new GroupedLimitIterator(sortedIter, childOutput, partitionSpec, limitFunc)
          }
        }
      case null =>
        // Tungsten-managed memory only (map + rowArena) -- does not include keyGroups, the
        // eager JVM-heap array captureKeyGroupsFromMap builds below, which is deliberately not
        // folded into this estimate (see that method's doc: it scales with the query's own
        // numKeys/slotCount, not an unbounded multiplier, and a precise byte accounting would
        // need a reflection-based size walk too slow to run here on every finishAccumulator).
        peakMemory.set(math.max(peakMemory.value, map.getPeakMemoryUsedBytes + rowArena.bytesUsed))
        // Phase 1: eagerly capture every key's slot metadata during the one destructive pass the
        // map's iterator allows. The candidate linked lists themselves are left untouched in
        // rowArena for Phase 3 to walk directly.
        keyGroups = captureKeyGroupsFromMap()
        // Phase 2: sort the captured keys globally by partitionSpec. Ascending by
        // partitionKeyOrdering already IS the desired final output order -- do not invert it.
        Arrays.sort(keyGroups, (a: RankKeyGroup, b: RankKeyGroup) =>
          partitionKeyOrdering.compare(a.partitionKey, b.partitionKey))
        // The map's own entries are no longer needed -- everything required to produce output is
        // now in keyGroups/rowArena. rowArena itself stays alive: Phase 3 still needs it to walk
        // each key's candidate linked list and materialize rows from the addresses it finds there
        // (it frees itself via its own task-completion listener, see UnsafeRowArena).
        map.free()
        groupIdx = 0
        groupBucketed = false
    }
    // Mirrors SortExec.recordSortMetrics/HashAggregateCodegenHelper.finishAggregate: feeds this
    // operator's peak Tungsten usage into the Stage UI/REST API/SparkListener-visible task metric,
    // not just the SQL-plan-only peakMemory SQLMetric set above. Called exactly once per
    // accumulator instance (finishAccumulator is invoked once per interpreted eval() and once per
    // codegen'd operator instance), so this can't double-count.
    TaskContext.get().taskMetrics().incPeakExecutionMemory(peakMemory.value)
  }

  override def nextResultRow(resultRow: UnsafeRow): Boolean = {
    if (fallbackIter != null) {
      if (fallbackIter.hasNext) {
        val r = fallbackIter.next().asInstanceOf[UnsafeRow]
        resultRow.pointTo(r.getBaseObject, r.getBaseOffset, r.getSizeInBytes)
        numOutputRows += 1
        true
      } else {
        false
      }
    } else {
      while (true) {
        if (groupIdx >= keyGroups.length) {
          if (uncommittedOutputRows > 0) {
            numOutputRows += uncommittedOutputRows
            uncommittedOutputRows = 0
          }
          return false
        }
        val group = keyGroups(groupIdx)
        if (!groupBucketed) {
          currentAddress = bucketCandidates(group)
          groupBucketed = true
        }
        if (currentAddress == UnsafeRowArena.NO_NEXT) {
          groupIdx += 1
          groupBucketed = false
        } else {
          currentAddress = rowArena.getRowAndNext(currentAddress, resultRow)
          uncommittedOutputRows += 1
          if (uncommittedOutputRows == HashGroupLimitAccumulator.OUTPUT_ROWS_METRIC_BATCH_SIZE) {
            numOutputRows += HashGroupLimitAccumulator.OUTPUT_ROWS_METRIC_BATCH_SIZE
            uncommittedOutputRows = 0
          }
          return true
        }
      }
      false
    }
  }

  /**
   * Drains *every* candidate row ever admitted (not filtered by current slot membership, unlike
   * [[nextResultRow]]): a row discarded by [[consumeRow]] (never appended at all) is
   * permanently, correctly excluded regardless of future data (see the class doc's "preceding
   * weight" argument), but a row that *was* appended and later had its slot evicted is not
   * necessarily excluded from the *true*, whole-stream answer -- re-sorting and re-running it
   * through [[RankLimitIterator]]/[[DenseRankLimitIterator]] alongside every row consumed after
   * the fallback switch recomputes the correct cutoff from scratch, so including a few extra
   * (ultimately filtered-out) rows here is harmless, merely redundant. Used by
   * [[buildFallbackSorter]] -- see
   * [[HashRowNumberGroupLimitAccumulator.drainWinnersAndFreeStructures]] for why the drain-then-
   * free ordering matters.
   */
  private def drainCandidatesAndFreeStructures(): ArrayBuffer[UnsafeRow] = {
    val candidates = new ArrayBuffer[UnsafeRow](map.getNumKeys() * limit)
    val scratchRow = new UnsafeRow(childOutput.length)
    val mapIter = map.iterator()
    while (mapIter.next()) {
      var address = mapIter.getValue.getLong(headAddressOrdinal)
      while (address != UnsafeRowArena.NO_NEXT) {
        candidates += rowArena.getRow(address, scratchRow).copy()
        address = rowArena.getNext(address)
      }
    }
    peakMemory.set(math.max(peakMemory.value, map.getPeakMemoryUsedBytes + rowArena.bytesUsed))
    map.free()
    rowArena.free()
    candidates
  }

  /**
   * Builds the fallback sorter -- the same (spill-capable) sorter
   * [[org.apache.spark.sql.execution.SortExec]] itself uses, regardless of `mode` -- seeded with
   * every drained candidate. See [[HashGroupLimitAccumulator.buildSorterFromRows]] for the shared
   * sort-construction logic.
   */
  protected def buildFallbackSorter(): UnsafeExternalRowSorter =
    buildSorterFromRows(drainCandidatesAndFreeStructures())
}
