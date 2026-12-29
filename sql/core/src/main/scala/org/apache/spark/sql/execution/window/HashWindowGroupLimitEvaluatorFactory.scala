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

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.{PartitionEvaluator, PartitionEvaluatorFactory, TaskContext}
import org.apache.spark.memory.{MemoryConsumer, TaskMemoryManager}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, Expression, SortOrder, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateOrdering
import org.apache.spark.sql.catalyst.util.{UnsafeRowKeyOperations, UnsafeRowUtils}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.{ByteType, DataType, DateType, DayTimeIntervalType, IntegerType, LongType, ShortType, StructField, StructType, TimestampNTZType, TimestampType, YearMonthIntervalType}
import org.apache.spark.unsafe.Platform
import org.apache.spark.unsafe.array.{ByteArrayMethods, LongArray}
import org.apache.spark.unsafe.memory.MemoryBlock

/**
 * Partition evaluator factory for streaming Tungsten hash-based [[PartialHash]] top-1
 * [[WindowGroupLimitExec]] (`RowNumber`, `limit = 1`, non-empty `partitionSpec`).
 */
private[window] class HashWindowGroupLimitEvaluatorFactory(
    partitionSpec: Seq[Expression],
    orderSpec: Seq[SortOrder],
    childOutput: Seq[Attribute],
    maxBytes: Long,
    minRows: Long,
    minCompaction: Double,
    minCompactionToSpill: Double,
    numOutputRows: SQLMetric,
    numFlushes: SQLMetric,
    numPassthroughRows: SQLMetric,
    peakMemory: SQLMetric)
  extends PartitionEvaluatorFactory[InternalRow, InternalRow] {

  override def createEvaluator(): PartitionEvaluator[InternalRow, InternalRow] = {
    new PartitionEvaluator[InternalRow, InternalRow] {
      override def eval(
          partitionIndex: Int,
          inputs: Iterator[InternalRow]*): Iterator[InternalRow] = {
        val tc = TaskContext.get()
        assert(tc != null, "TaskContext must be set when executing HashTop1LimitIterator")
        // Bound how much memory this non-cooperating consumer (see `TungstenTop1Arena.spill`)
        // can hold onto: never more than this task's own fair share of a single Tungsten page,
        // regardless of how high `maxBytes` is configured.
        val effectiveMaxBytes = math.min(maxBytes, tc.taskMemoryManager().pageSizeBytes())
        new HashTop1LimitIterator(
          inputs.head,
          childOutput,
          partitionSpec,
          orderSpec,
          tc,
          effectiveMaxBytes,
          minRows,
          minCompaction,
          minCompactionToSpill,
          numOutputRows,
          numFlushes,
          numPassthroughRows,
          peakMemory)
      }
    }
  }
}

/**
 * Tungsten memory arena backed by [[TaskMemoryManager]] [[MemoryBlock]] pages and [[LongArray]]
 * index tables. Supports both ON_HEAP and OFF_HEAP Tungsten memory modes with zero per-row Java
 * heap object allocation.
 *
 * Page layout:
 * - The first 8 bytes of every data page are left unused so that `encodePageNumberAndOffset` is
 *   guaranteed non-zero in both ON_HEAP and OFF_HEAP modes, allowing `0L` to represent an empty
 *   slot in zeroed [[LongArray]] index tables.
 * - Value record (8-byte aligned): `[4B allocSize][4B rowSize][rowBytes (padded to 8B)]`.
 *   In-place updates reuse the slot whenever `newRowSize <= allocSize`.
 * - Key record (8-byte aligned): `[4B keySize][4B padding][keyBytes (padded to 8B)]`.
 */
private[window] final class TungstenTop1Arena(
    tmm: TaskMemoryManager,
    maxBytes: Long,
    peakMemory: SQLMetric)
  extends MemoryConsumer(tmm, tmm.getTungstenMemoryMode) {

  import TungstenTop1Arena._

  private val dataPages = new ArrayBuffer[MemoryBlock]()
  private val maxDataPageSize: Long =
    math.min(maxBytes, math.min(MAX_DATA_PAGE_SIZE, tmm.pageSizeBytes()))
  private var nextDataPageSize: Long = math.min(INITIAL_DATA_PAGE_SIZE, maxDataPageSize)
  private var currentPage: MemoryBlock = _
  private var pageCursor: Long = 0L
  private var pageEnd: Long = 0L
  private var peakBytes: Long = 0L

  /**
   * Always returns `0L`: this arena holds exactly one best-row-per-key candidate for every
   * partition key seen so far, with no secondary representation to fall back to, so there is no
   * way to honor a request to release memory without losing data.
   *
   * A third-party spill request (`trigger ne this`) would have to flush and free pages
   * synchronously from inside the caller's own `acquireExecutionMemory` call stack, with no
   * iterator output channel available there to emit the freed candidate rows first; freeing them
   * anyway (e.g. via `freeAll()`) would silently drop the only surviving row for some partition
   * keys. A self-triggered request (`trigger eq this`, the path `TaskMemoryManager
   * .acquireExecutionMemory` takes when this consumer is itself the one requesting more memory)
   * would reenter `insertOrUpdate` mid-call while it still holds a reference to the just-freed
   * `indexArray`/data pages, risking use-after-free. A real implementation of this method would
   * have to solve both before it can safely free anything, which is exactly the problem this
   * arena's never-spills-to-disk design (see [[HashTop1LimitIterator]]) avoids by construction.
   *
   * As a result this operator never participates in `TaskMemoryManager`'s cross-consumer
   * memory-pressure protocol the way, e.g., `HashAggregateExec`'s spillable aggregation map does:
   * under memory pressure it can force sibling consumers in the same task to spill more of their
   * own data than they otherwise would. `maxBytes` is clamped against the task's own
   * `pageSizeBytes()` (see `HashWindowGroupLimitEvaluatorFactory.createEvaluator`) to bound how
   * much memory this non-cooperating consumer can hold onto.
   */
  override def spill(size: Long, trigger: MemoryConsumer): Long = 0L

  def tryAllocateLongArray(numLongs: Int): LongArray = {
    val bytes = numLongs.toLong * 8L
    val page = tryAllocatePage(bytes, bytes)
    if (page == null) {
      return null
    }
    val arr = new LongArray(page)
    arr.zeroOut()
    arr
  }

  def releaseLongArray(arr: LongArray): Unit = {
    if (arr != null) {
      freePage(arr.memoryBlock())
    }
  }

  def appendValue(row: UnsafeRow): Long = {
    val rowSize = row.getSizeInBytes
    val allocSize = ByteArrayMethods.roundNumberOfBytesToNearestWord(rowSize)
    val recordBytes = 8L + allocSize
    val offset = allocateRecord(recordBytes)
    if (offset == 0L) {
      return 0L
    }
    val page = currentPage
    val base = page.getBaseObject
    Platform.putInt(base, offset, allocSize)
    Platform.putInt(base, offset + 4L, rowSize)
    Platform.copyMemory(row.getBaseObject, row.getBaseOffset, base, offset + 8L, rowSize)
    tmm.encodePageNumberAndOffset(page, offset)
  }

  def updateValue(valAddr: Long, row: UnsafeRow): Long = {
    val base = tmm.getPage(valAddr)
    val offset = tmm.getOffsetInPage(valAddr)
    val allocSize = Platform.getInt(base, offset)
    val rowSize = row.getSizeInBytes
    if (rowSize <= allocSize) {
      Platform.putInt(base, offset + 4L, rowSize)
      Platform.copyMemory(row.getBaseObject, row.getBaseOffset, base, offset + 8L, rowSize)
      valAddr
    } else {
      appendValue(row)
    }
  }

  def appendKey(key: UnsafeRow): Long = {
    val keySize = key.getSizeInBytes
    val alignedSize = ByteArrayMethods.roundNumberOfBytesToNearestWord(keySize)
    val recordBytes = 8L + alignedSize
    val offset = allocateRecord(recordBytes)
    if (offset == 0L) {
      return 0L
    }
    val page = currentPage
    val base = page.getBaseObject
    Platform.putInt(base, offset, keySize)
    Platform.copyMemory(key.getBaseObject, key.getBaseOffset, base, offset + 8L, keySize)
    tmm.encodePageNumberAndOffset(page, offset)
  }

  def pointToValue(valAddr: Long, target: UnsafeRow): Unit = {
    val base = tmm.getPage(valAddr)
    val offset = tmm.getOffsetInPage(valAddr)
    val rowSize = Platform.getInt(base, offset + 4L)
    target.pointTo(base, offset + 8L, rowSize)
  }

  def pointToKey(keyAddr: Long, target: UnsafeRow): Unit = {
    val base = tmm.getPage(keyAddr)
    val offset = tmm.getOffsetInPage(keyAddr)
    val keySize = Platform.getInt(base, offset)
    target.pointTo(base, offset + 8L, keySize)
  }

  def freeDataPages(): Unit = {
    var i = 0
    while (i < dataPages.length) {
      freePage(dataPages(i))
      i += 1
    }
    dataPages.clear()
    currentPage = null
    pageCursor = 0L
    pageEnd = 0L
    nextDataPageSize = math.min(INITIAL_DATA_PAGE_SIZE, maxDataPageSize)
  }

  private def allocateRecord(recordBytes: Long): Long = {
    if (currentPage == null || pageCursor + recordBytes > pageEnd) {
      // Reserve 8 leading bytes on every page so encoded addresses are never 0L.
      val minRequired = 8L + recordBytes
      val desired = math.max(minRequired, nextDataPageSize)
      val page = tryAllocatePage(desired, minRequired)
      if (page == null) {
        return 0L
      }
      dataPages += page
      currentPage = page
      pageCursor = page.getBaseOffset + 8L
      pageEnd = page.getBaseOffset + page.size()
      nextDataPageSize = math.min(maxDataPageSize, nextDataPageSize * 2L)
    }
    val offset = pageCursor
    pageCursor += recordBytes
    offset
  }

  private def tryAllocatePage(desiredSize: Long, minRequired: Long): MemoryBlock = {
    if (dataPages.length >= MAX_DATA_PAGES) {
      return null
    }
    val remaining = maxBytes - getUsed
    if (remaining < minRequired || minRequired > TaskMemoryManager.MAXIMUM_PAGE_SIZE_BYTES) {
      return null
    }
    val capped = math.min(
      desiredSize,
      math.min(remaining, TaskMemoryManager.MAXIMUM_PAGE_SIZE_BYTES))
    val page = taskMemoryManager.allocatePage(capped, this)
    if (page == null) {
      return null
    }
    if (page.size() < minRequired) {
      taskMemoryManager.freePage(page, this)
      return null
    }
    val nowUsed = used.addAndGet(page.size())
    if (nowUsed > peakBytes) {
      peakBytes = nowUsed
      if (peakMemory != null) {
        peakMemory.set(peakBytes)
      }
    }
    page
  }
}

private[window] object TungstenTop1Arena {
  private val INITIAL_DATA_PAGE_SIZE: Long = 64L * 1024L
  private val MAX_DATA_PAGE_SIZE: Long = 4L * 1024L * 1024L
  private val MAX_DATA_PAGES: Int = 1024
}

/**
 * Bounded open-addressing hash map from partition key to best row under `orderSpec`.
 */
private[window] sealed trait Top1HashMap {
  def numEntries: Int
  def insertOrUpdate(row: UnsafeRow): Boolean
  def resetFlush(): Unit
  def nextFlushedRow(target: UnsafeRow): Boolean
  def freeAll(): Unit
}

/** Closed set of physical widths a single-long-key partition column can be stored as. */
private[window] sealed trait LongKeyKind
private[window] case object KeyByte extends LongKeyKind
private[window] case object KeyShort extends LongKeyKind
private[window] case object KeyInt extends LongKeyKind
private[window] case object KeyLong extends LongKeyKind

/**
 * Shared open-addressing scaffolding (capacity growth, linear-probe flush iteration, and page
 * release) for [[SingleLongTop1Map]] and [[GenericTop1Map]]. Every slot is `slotStride` longs
 * wide, with the first long always the value address, doubling as the occupied/empty marker.
 *
 * Subclasses differ only in slot width and in how a slot is rehashed into a grown index
 * (`rehashSlot`): [[SingleLongTop1Map]] rehashes by re-mixing the integral key stored inline in
 * the slot, while [[GenericTop1Map]] rehashes from the hash precomputed at insert time and stored
 * alongside the key/value addresses. The insert/lookup hot path (`insertOrUpdate`) is
 * deliberately left unshared, since the single-long-key path inlines its key directly in the
 * index slot while the generic path stores a separate key record in the arena.
 */
private[window] abstract class OpenAddressingTop1Map(
    arena: TungstenTop1Arena,
    initialCapacity: Int,
    slotStride: Int,
    maxCapacity: Int)
  extends Top1HashMap {

  protected var indexArray: LongArray = _
  protected var capacity: Int = 0
  protected var mask: Int = 0
  protected var growThreshold: Int = 0
  protected var entries: Int = 0
  private var flushSlot: Int = 0

  override def numEntries: Int = entries

  /**
   * Rewrites the occupied slot at `oldBaseIdx` of `oldArr` into its rehashed position in `newArr`
   * (sized for `newMask`), copying every field `insertOrUpdate` writes for that slot.
   */
  protected def rehashSlot(
      oldArr: LongArray, oldBaseIdx: Int, newArr: LongArray, newMask: Int): Unit

  /**
   * Hook for a subclass's own out-of-band flush state (only [[SingleLongTop1Map]]'s null-key fast
   * path has one); checked before iterating the index array.
   */
  protected def nextSpecialFlushedRow(target: UnsafeRow): Boolean = false

  /** Hook to reset a subclass's own out-of-band flush cursor alongside `flushSlot`. */
  protected def resetSpecialFlush(): Unit = ()

  /** Hook to free a subclass's own out-of-band state alongside the index array and data pages. */
  protected def freeSpecial(): Unit = ()

  protected def initIndex(): Boolean = {
    val arr = arena.tryAllocateLongArray(initialCapacity * slotStride)
    if (arr == null) {
      return false
    }
    indexArray = arr
    capacity = initialCapacity
    mask = initialCapacity - 1
    growThreshold = initialCapacity >>> 1
    true
  }

  protected def growIndex(): Boolean = {
    if (capacity >= maxCapacity) {
      return false
    }
    val newCap = capacity << 1
    val newArr = arena.tryAllocateLongArray(newCap * slotStride)
    if (newArr == null) {
      return false
    }
    val oldArr = indexArray
    val oldCap = capacity
    val newMask = newCap - 1
    var i = 0
    while (i < oldCap) {
      val oldIdx = i * slotStride
      if (oldArr.get(oldIdx) != 0L) {
        rehashSlot(oldArr, oldIdx, newArr, newMask)
      }
      i += 1
    }
    arena.releaseLongArray(oldArr)
    indexArray = newArr
    capacity = newCap
    mask = newMask
    growThreshold = newCap >>> 1
    true
  }

  override def resetFlush(): Unit = {
    flushSlot = 0
    resetSpecialFlush()
  }

  override def nextFlushedRow(target: UnsafeRow): Boolean = {
    if (nextSpecialFlushedRow(target)) {
      return true
    }
    val arr = indexArray
    if (arr == null) {
      return false
    }
    var s = flushSlot
    val cap = capacity
    while (s < cap) {
      val valAddr = arr.get(s * slotStride)
      if (valAddr != 0L) {
        flushSlot = s + 1
        arena.pointToValue(valAddr, target)
        return true
      }
      s += 1
    }
    flushSlot = cap
    false
  }

  override def freeAll(): Unit = {
    arena.releaseLongArray(indexArray)
    indexArray = null
    arena.freeDataPages()
    capacity = 0
    mask = 0
    growThreshold = 0
    entries = 0
    freeSpecial()
  }
}

/**
 * Specialized Tungsten map for a single integral / date / timestamp partition key attribute.
 * Stores `(valAddr: Long, key: Long)` directly in a [[LongArray]] (2 longs/slot) with a dedicated
 * `nullKeyValAddr` slot, avoiding `UnsafeProjection` and key serialization on the hot path.
 */
private[window] final class SingleLongTop1Map(
    arena: TungstenTop1Arena,
    keyOrdinal: Int,
    keyKind: LongKeyKind,
    ordering: Ordering[InternalRow],
    numOutputFields: Int,
    initialCapacity: Int)
  extends OpenAddressingTop1Map(
    arena, initialCapacity, slotStride = 2, HashTop1LimitIterator.MAX_SINGLE_LONG_CAPACITY) {

  import HashTop1LimitIterator._

  private var nullKeyValAddr: Long = 0L
  private var flushEmittedNull: Boolean = false
  private val compareRow = new UnsafeRow(numOutputFields)

  override def insertOrUpdate(row: UnsafeRow): Boolean = {
    if (indexArray == null && !initIndex()) {
      return false
    }
    if (row.isNullAt(keyOrdinal)) {
      if (nullKeyValAddr == 0L) {
        val addr = arena.appendValue(row)
        if (addr == 0L) {
          return false
        }
        nullKeyValAddr = addr
        entries += 1
        return true
      } else {
        arena.pointToValue(nullKeyValAddr, compareRow)
        if (ordering.compare(row, compareRow) < 0) {
          val updated = arena.updateValue(nullKeyValAddr, row)
          if (updated == 0L) {
            return false
          }
          nullKeyValAddr = updated
        }
        return true
      }
    }

    val k = readLongKey(row)
    var slot = mix64(k) & mask
    var arr = indexArray

    while (true) {
      val baseIdx = slot << 1
      val valAddr = arr.get(baseIdx)
      if (valAddr == 0L) {
        if (entries >= growThreshold) {
          if (!growIndex()) {
            return false
          }
          arr = indexArray
          slot = mix64(k) & mask
          while (arr.get(slot << 1) != 0L) {
            slot = (slot + 1) & mask
          }
        }
        val newAddr = arena.appendValue(row)
        if (newAddr == 0L) {
          return false
        }
        val insertIdx = slot << 1
        arr.set(insertIdx, newAddr)
        arr.set(insertIdx + 1, k)
        entries += 1
        return true
      } else if (arr.get(baseIdx + 1) == k) {
        arena.pointToValue(valAddr, compareRow)
        if (ordering.compare(row, compareRow) < 0) {
          val updated = arena.updateValue(valAddr, row)
          if (updated == 0L) {
            return false
          }
          if (updated != valAddr) {
            arr.set(baseIdx, updated)
          }
        }
        return true
      }
      slot = (slot + 1) & mask
    }
    true
  }

  override protected def rehashSlot(
      oldArr: LongArray, oldBaseIdx: Int, newArr: LongArray, newMask: Int): Unit = {
    val valAddr = oldArr.get(oldBaseIdx)
    val k = oldArr.get(oldBaseIdx + 1)
    var slot = mix64(k) & newMask
    while (newArr.get(slot << 1) != 0L) {
      slot = (slot + 1) & newMask
    }
    val newIdx = slot << 1
    newArr.set(newIdx, valAddr)
    newArr.set(newIdx + 1, k)
  }

  override protected def nextSpecialFlushedRow(target: UnsafeRow): Boolean = {
    if (!flushEmittedNull && nullKeyValAddr != 0L) {
      flushEmittedNull = true
      arena.pointToValue(nullKeyValAddr, target)
      true
    } else {
      false
    }
  }

  override protected def resetSpecialFlush(): Unit = {
    flushEmittedNull = false
  }

  override protected def freeSpecial(): Unit = {
    nullKeyValAddr = 0L
  }

  private def readLongKey(row: UnsafeRow): Long = keyKind match {
    case KeyLong => row.getLong(keyOrdinal)
    case KeyInt => row.getInt(keyOrdinal).toLong
    case KeyShort => row.getShort(keyOrdinal).toLong
    case KeyByte => row.getByte(keyOrdinal).toLong
  }
}

/**
 * Generic Tungsten map for multi-column, variable-length, or floating-point binary-stable
 * partition keys. Stores `(valAddr: Long, keyAddr: Long, hash: Long)` in a [[LongArray]] (3
 * longs/slot). [[SemanticGenericTop1Map]] extends this for collated (non-binary-stable) keys,
 * overriding only hashing/equality so the common binary-stable path never pays a per-row branch.
 */
private[window] class GenericTop1Map(
    arena: TungstenTop1Arena,
    partitionSpec: Seq[Expression],
    output: Seq[Attribute],
    ordering: Ordering[InternalRow],
    initialCapacity: Int)
  extends OpenAddressingTop1Map(
    arena, initialCapacity, slotStride = 3, HashTop1LimitIterator.MAX_GENERIC_CAPACITY) {

  import HashTop1LimitIterator._

  private val keyProj = UnsafeProjection.create(partitionSpec, output)
  private val existingKeyRow = new UnsafeRow(partitionSpec.length)
  private val compareRow = new UnsafeRow(output.length)

  protected def computeHash(key: UnsafeRow): Int = key.hashCode()

  protected def keysEqual(existing: UnsafeRow, key: UnsafeRow): Boolean = existing.equals(key)

  override def insertOrUpdate(row: UnsafeRow): Boolean = {
    if (indexArray == null && !initIndex()) {
      return false
    }

    val key = keyProj(row)
    val hash = computeHash(key)
    val hashLong = hash.toLong
    var slot = mix32(hash) & mask
    var arr = indexArray

    while (true) {
      val baseIdx = slot * 3
      val valAddr = arr.get(baseIdx)
      if (valAddr == 0L) {
        if (entries >= growThreshold) {
          if (!growIndex()) {
            return false
          }
          arr = indexArray
          slot = mix32(hash) & mask
          while (arr.get(slot * 3) != 0L) {
            slot = (slot + 1) & mask
          }
        }
        val keyAddr = arena.appendKey(key)
        if (keyAddr == 0L) {
          return false
        }
        val newValAddr = arena.appendValue(row)
        if (newValAddr == 0L) {
          return false
        }
        val insertIdx = slot * 3
        arr.set(insertIdx, newValAddr)
        arr.set(insertIdx + 1, keyAddr)
        arr.set(insertIdx + 2, hashLong)
        entries += 1
        return true
      } else if (arr.get(baseIdx + 2) == hashLong) {
        arena.pointToKey(arr.get(baseIdx + 1), existingKeyRow)
        if (keysEqual(existingKeyRow, key)) {
          arena.pointToValue(valAddr, compareRow)
          if (ordering.compare(row, compareRow) < 0) {
            val updated = arena.updateValue(valAddr, row)
            if (updated == 0L) {
              return false
            }
            if (updated != valAddr) {
              arr.set(baseIdx, updated)
            }
          }
          return true
        }
      }
      slot = (slot + 1) & mask
    }
    true
  }

  override protected def rehashSlot(
      oldArr: LongArray, oldBaseIdx: Int, newArr: LongArray, newMask: Int): Unit = {
    val valAddr = oldArr.get(oldBaseIdx)
    val keyAddr = oldArr.get(oldBaseIdx + 1)
    val hashLong = oldArr.get(oldBaseIdx + 2)
    var slot = mix32(hashLong.toInt) & newMask
    while (newArr.get(slot * 3) != 0L) {
      slot = (slot + 1) & newMask
    }
    val newIdx = slot * 3
    newArr.set(newIdx, valAddr)
    newArr.set(newIdx + 1, keyAddr)
    newArr.set(newIdx + 2, hashLong)
  }
}

/**
 * Collation-aware variant of [[GenericTop1Map]] for non-binary-stable partition keys, chosen at
 * construction time (see `HashTop1LimitIterator.createMap`) so the common binary-stable path in
 * [[GenericTop1Map]] never carries a per-row null-check branch for this case.
 */
private[window] final class SemanticGenericTop1Map(
    arena: TungstenTop1Arena,
    partitionSpec: Seq[Expression],
    output: Seq[Attribute],
    ordering: Ordering[InternalRow],
    initialCapacity: Int,
    keyOps: UnsafeRowKeyOperations)
  extends GenericTop1Map(arena, partitionSpec, output, ordering, initialCapacity) {

  override protected def computeHash(key: UnsafeRow): Int = keyOps.hash(key)

  override protected def keysEqual(existing: UnsafeRow, key: UnsafeRow): Boolean =
    existing.equals(key) || keyOps.areEqual(existing, key)
}

/**
 * Streaming Tungsten hash-based partial top-1 iterator for `RowNumber` with `limit = 1`.
 *
 * The adaptive bypass decision has its own confs (`minRows`/`minCompaction`/`minCompactionToSpill`
 * under `spark.sql.execution.windowGroupLimitHashPartial.*`), since partition-key cardinality
 * under this operator's flush-based (rather than spill-based) memory budget does not share a
 * natural parameter scale with `HashAggregateExec`'s grouping-key cardinality -- but the decision
 * algorithm itself mirrors `TungstenAggregationIterator.processInputs`'s windowed, per-epoch
 * design, the one backing that operator's own `SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_MIN_ROWS` /
 * `_MIN_COMPACTION` / `_MIN_COMPACTION_TO_SPILL`: a periodic check every `minRows` rows compares
 * that most recent `minRows`-row window's own compaction against `minCompaction`, giving an
 * ineffective window another chance exactly as long as each successive window's own ratio keeps
 * measurably improving on the one before it (see `lastWindowRatio`) before bypassing -- one lone
 * bad window does not yet distinguish a partition-key space that is merely wider than `minRows`
 * (where every window's ratio reliably improves on the last, for as many windows as it takes to
 * cross `minCompaction`) from a genuinely unbounded one (where it never improves at all). A check
 * whenever the hash map is about to flush (the equivalent of the aggregation map's spill)
 * compares the epoch's recent window -- rows and entries added since the periodic check before
 * last -- against the higher `minCompactionToSpill`. All checks measure "processed rows /
 * distinct partition keys retained", the same ratio the aggregation side measures as "processed
 * rows / distinct grouping keys retained". Unlike `TungstenAggregationIterator`, which keeps a
 * bypassed map frozen in memory (later combined with pass-through rows, since a spilled epoch's
 * output is only ever assembled once at the very end), this iterator has no merge step to defer
 * to: there is no sort-based fallback for top-1 selection, so a full hash map is always flushed
 * downstream and freed here, whether or not this flush is the one that triggers the bypass
 * decision. Flushing (rather than the bounded Tungsten arena filling or an OOM) is also what
 * starts a new epoch, mirroring how a spill starts a new in-memory map epoch for
 * `TungstenAggregationIterator`.
 *
 * Unlike `TungstenAggregationIterator`'s bypass, which is permanent for the rest of the task,
 * this one periodically re-probes: every `reprobeRows` pass-through rows it gives hashing one
 * more full epoch's chance (reusing the same already-freed map and the checks above), since nothing
 * about a partition's key distribution guarantees it stays equally (in)effective to hash for the
 * rest of the partition. A probe that fails costs one more bounded, infrequent flush; one that
 * succeeds resumes real compaction for however much of the partition remains.
 */
private[window] final class HashTop1LimitIterator(
    input: Iterator[InternalRow],
    output: Seq[Attribute],
    partitionSpec: Seq[Expression],
    orderSpec: Seq[SortOrder],
    taskContext: TaskContext,
    maxBytes: Long,
    minRows: Long,
    minCompaction: Double,
    minCompactionToSpill: Double,
    numOutputRows: SQLMetric,
    numFlushes: SQLMetric,
    numPassthroughRows: SQLMetric,
    peakMemory: SQLMetric)
  extends Iterator[InternalRow] {

  import HashTop1LimitIterator._

  private val arena = new TungstenTop1Arena(taskContext.taskMemoryManager(), maxBytes, peakMemory)
  private val map: Top1HashMap = createMap(arena, partitionSpec, orderSpec, output, maxBytes)
  private val emitRow = new UnsafeRow(output.length)

  taskContext.addTaskCompletionListener[Unit](_ => close())

  // Rows processed in the current epoch (since iterator start, or since the last flush). Reset
  // to 0 at the start of every epoch, exactly like TungstenAggregationIterator's `processedRows`.
  private var processedRows: Long = 0L
  // The processed-row count at which the compaction ratio is evaluated next. Advances by
  // `minRows` after a periodic check that keeps hashing, and resets to `minRows` on a new epoch.
  private var nextCheckRow: Long = minRows
  // The epoch's entry count at its last periodic check, and at the check before that, where the
  // window of recent rows the flush check judges starts: `windowRows`/`windowEntries` below.
  private var checkEntries: Long = 0L
  private var windowEntries: Long = 0L
  // The flush check waits for `minRows` rows of the current epoch, and for at least one row when
  // `minRows = 0`.
  private val flushCheckMinRows: Long = math.max(minRows, 1L)
  // The most recent periodic check's own window ratio (see `windowRatio` below), when that
  // window fell short of `minCompaction`; `Double.NegativeInfinity` otherwise (including at the
  // start of every epoch), so the very next ineffective window always counts as "improving" on
  // it and is given a chance rather than bypassing immediately. A single ineffective window is
  // not enough to bypass on its own: under a partition-key space genuinely larger than `minRows`
  // but still far smaller than the row count (the scenario this bypass exists for), the very
  // first window alone looks just as ineffective as truly unbounded keys would -- by the coupon
  // collector effect, almost every row in that first window is still a brand new key either way.
  // Comparing each ineffective window's ratio to the previous one is how this tells the two
  // apart without estimating cardinality: under a bounded key space, the rate of new keys per
  // window strictly declines as more of the space gets sampled, so every window's ratio measures
  // strictly better than the last, for as many windows as it takes to cross `minCompaction` --
  // which, the wider the key space is relative to `minRows`, can take more than just one or two
  // such windows (see `HashWindowGroupLimitSuite`'s "Adaptive bypass: wide key space needs
  // patience but unbounded keys still bypass promptly" test for a worked example). Under
  // genuinely unbounded keys the ratio instead stays exactly flat window over window, so this
  // never waits more than one extra `minRows`-row window before bypassing that case.
  private var lastWindowRatio: Double = Double.NegativeInfinity

  // Resets the five epoch-scoped counters above to their start-of-epoch values. Called both when
  // a flush starts a new in-memory epoch (fillBatch) and when a re-probe gives hashing another
  // epoch's chance (advance) -- deliberately excludes `bypass`/`passthroughRowsSinceProbe`, which
  // each call site manages itself (fillBatch leaves `bypass` as whatever it just decided, while
  // advance explicitly clears both when lifting a bypass).
  private def resetEpochCounters(): Unit = {
    processedRows = 0L
    nextCheckRow = minRows
    checkEntries = 0L
    windowEntries = 0L
    lastWindowRatio = Double.NegativeInfinity
  }

  private def windowRows: Long = math.max(0L, nextCheckRow - 2 * minRows)

  // Whether `rows` processed rows fail to collapse into `entries` retained partition keys by at
  // least `threshold`.
  private def ineffective(rows: Long, entries: Long, threshold: Double): Boolean =
    rows < entries.toDouble * threshold

  // Rows retained per entry over the window being judged; `Double.PositiveInfinity` when the
  // window added no new entries at all (the best possible outcome, never "ineffective").
  private def windowRatio(rows: Long, entries: Long): Double =
    if (entries <= 0L) Double.PositiveInfinity else rows.toDouble / entries.toDouble

  // Once bypassed, re-probe hashing every this many pass-through rows, mirroring Trino's
  // PartialAggregationController, which periodically re-enables partial aggregation in case the
  // input's cardinality improves later in the partition -- a case neither this iterator nor
  // TungstenAggregationIterator's own bypass can otherwise ever recover from once bypass is set.
  // The multiplier (200) mirrors Trino's own choice of 200x its disable check's own window; not
  // yet exposed as its own conf. A probe costs one full epoch's worth of hashing (at least
  // `minRows` rows, more if the trend keeps improving) before confirming or reverting the bypass,
  // so this trades a bounded, infrequent CPU cost for a chance to recover from a key distribution
  // that only turns favorable partway through the partition. Saturates to `Long.MaxValue` instead
  // of overflowing: `minRows` (and so `flushCheckMinRows`) has no configured upper bound, and an
  // overflowed-negative `reprobeRows` would make every single pass-through row re-probe.
  private val reprobeRows: Long =
    try {
      Math.multiplyExact(flushCheckMinRows, 200L)
    } catch {
      case _: ArithmeticException => Long.MaxValue
    }
  private var passthroughRowsSinceProbe: Long = 0L

  private var bypass: Boolean = false
  private var flushing: Boolean = false
  private var pendingRow: UnsafeRow = _
  private var nextToEmit: UnsafeRow = _
  private var closed: Boolean = false

  override def hasNext: Boolean = {
    if (nextToEmit != null) {
      return true
    }
    if (closed) {
      return false
    }
    advance()
    nextToEmit != null
  }

  override def next(): InternalRow = {
    if (!hasNext) {
      throw new NoSuchElementException
    }
    val res = nextToEmit
    nextToEmit = null
    if (numOutputRows != null) {
      numOutputRows += 1
    }
    res
  }

  private def advance(): Unit = {
    while (nextToEmit == null && !closed) {
      if (flushing) {
        if (map.nextFlushedRow(emitRow)) {
          nextToEmit = emitRow
        } else {
          finishFlush()
        }
      } else if (bypass) {
        if (passthroughRowsSinceProbe >= reprobeRows && (pendingRow != null || input.hasNext)) {
          // Give hashing another full epoch's chance: the map was already freed by the flush
          // that set `bypass`, so it is ready to reuse, and resetting the epoch counters below
          // makes `fillBatch` treat this exactly like starting a fresh epoch after any other
          // flush. `pendingRow`, if set, is picked up by `fillBatch` itself.
          bypass = false
          passthroughRowsSinceProbe = 0L
          resetEpochCounters()
        } else if (pendingRow != null) {
          nextToEmit = pendingRow
          pendingRow = null
          passthroughRowsSinceProbe += 1
          if (numPassthroughRows != null) {
            numPassthroughRows += 1
          }
        } else if (input.hasNext) {
          nextToEmit = input.next().asInstanceOf[UnsafeRow]
          passthroughRowsSinceProbe += 1
          if (numPassthroughRows != null) {
            numPassthroughRows += 1
          }
        } else {
          close()
        }
      } else {
        fillBatch()
      }
    }
  }

  private def finishFlush(): Unit = {
    flushing = false
    map.freeAll()
    if (pendingRow == null && !input.hasNext) {
      close()
    }
  }

  private def fillBatch(): Unit = {
    while (pendingRow != null || input.hasNext) {
      val row = if (pendingRow != null) {
        val r = pendingRow
        pendingRow = null
        r
      } else {
        input.next().asInstanceOf[UnsafeRow]
      }
      if (!map.insertOrUpdate(row)) {
        val entries = map.numEntries
        if (entries == 0) {
          // Single row alone exceeds available memory budget; free empty index and pass through.
          map.freeAll()
          nextToEmit = row
          if (numPassthroughRows != null) {
            numPassthroughRows += 1
          }
          return
        }
        // The map is full and would normally flush. Adaptive bypass may instead keep hashing
        // rows pointless: bypass this and all remaining rows through unfiltered, skipping the
        // (pointless, since there is no merge step to recover it later) cost of flushing again.
        if (processedRows >= flushCheckMinRows &&
            ineffective(processedRows - windowRows, entries - windowEntries,
              minCompactionToSpill)) {
          bypass = true
        }
        pendingRow = row.copy()
        if (numFlushes != null) {
          numFlushes += 1
        }
        flushing = true
        map.resetFlush()
        // The map starts a new in-memory epoch after this flush, so the counters restart and the
        // ratio of that epoch alone decides whether the remaining rows are bypassed.
        resetEpochCounters()
        return
      }
      processedRows += 1L
      // Periodic check: if the hash map is not collapsing enough rows over the most recent
      // `minRows`-row window, and that window's own ratio isn't at least an improvement on the
      // last ineffective window's (see `lastWindowRatio`), bypass it for the rest of the input.
      if (input.hasNext && processedRows == nextCheckRow) {
        val ratio = windowRatio(minRows, map.numEntries - checkEntries)
        if (ratio >= minCompaction || ratio > lastWindowRatio) {
          lastWindowRatio = if (ratio >= minCompaction) Double.NegativeInfinity else ratio
          nextCheckRow += minRows
          windowEntries = checkEntries
          checkEntries = map.numEntries
        } else {
          bypass = true
          if (map.numEntries > 0) {
            if (numFlushes != null) {
              numFlushes += 1
            }
            flushing = true
            map.resetFlush()
          }
          return
        }
      }
    }
    if (map.numEntries > 0) {
      flushing = true
      map.resetFlush()
    } else {
      close()
    }
  }

  private def close(): Unit = {
    if (!closed) {
      closed = true
      pendingRow = null
      nextToEmit = null
      map.freeAll()
    }
  }
}

private[window] object HashTop1LimitIterator {
  private val INITIAL_CAPACITY: Int = 1024
  // Bounded so `newCap * longsPerSlot` stays within Int.MaxValue / 8 bytes.
  private[window] val MAX_SINGLE_LONG_CAPACITY: Int = 1 << 26
  private[window] val MAX_GENERIC_CAPACITY: Int = 1 << 25

  private def isSingleLongKeyType(dt: DataType): Boolean = dt match {
    case ByteType | ShortType | IntegerType | LongType | DateType | TimestampType |
         TimestampNTZType | _: YearMonthIntervalType | _: DayTimeIntervalType => true
    case _ => false
  }

  private def computeInitialCapacity(maxBytes: Long, bytesPerSlot: Long): Int = {
    val maxCapForBudget = math.max(4L, maxBytes / (bytesPerSlot * 4L))
    math.max(4, Integer.highestOneBit(math.min(INITIAL_CAPACITY.toLong, maxCapForBudget).toInt))
  }

  private def createMap(
      arena: TungstenTop1Arena,
      partitionSpec: Seq[Expression],
      orderSpec: Seq[SortOrder],
      output: Seq[Attribute],
      maxBytes: Long): Top1HashMap = {
    val ordering = GenerateOrdering.generate(orderSpec, output)
    val singleOrd = partitionSpec match {
      case Seq(attr: AttributeReference) if isSingleLongKeyType(attr.dataType) =>
        output.indexWhere(_.exprId == attr.exprId)
      case _ => -1
    }
    if (singleOrd >= 0) {
      val kind = partitionSpec.head.dataType match {
        case ByteType => KeyByte
        case ShortType => KeyShort
        case IntegerType | DateType | _: YearMonthIntervalType => KeyInt
        case _ => KeyLong
      }
      new SingleLongTop1Map(
        arena, singleOrd, kind, ordering, output.length, computeInitialCapacity(maxBytes, 16L))
    } else {
      val partitionSchema = StructType(partitionSpec.zipWithIndex.map {
        case (e, i) => StructField(s"k$i", e.dataType, e.nullable)
      })
      val initialCapacity = computeInitialCapacity(maxBytes, 24L)
      if (UnsafeRowUtils.isBinaryStable(partitionSchema)) {
        new GenericTop1Map(arena, partitionSpec, output, ordering, initialCapacity)
      } else {
        new SemanticGenericTop1Map(
          arena, partitionSpec, output, ordering, initialCapacity,
          new UnsafeRowKeyOperations(partitionSchema))
      }
    }
  }

  // Mix 32-bit hash bits (Murmur3 finalizer).
  private[window] def mix32(h: Int): Int = {
    var x = h
    x ^= x >>> 16
    x *= 0x85ebca6b
    x ^= x >>> 13
    x *= 0xc2b2ae35
    x ^ (x >>> 16)
  }

  // Mix 64-bit integer key bits (Murmur3 fmix64) to spread sequential keys across power-of-2 slots.
  private[window] def mix64(k: Long): Int = {
    var x = k
    x ^= x >>> 33
    x *= 0xff51afd7ed558ccdL
    x ^= x >>> 33
    x *= 0xc4ceb9fe1a85ec53L
    (x ^ (x >>> 33)).toInt
  }
}
