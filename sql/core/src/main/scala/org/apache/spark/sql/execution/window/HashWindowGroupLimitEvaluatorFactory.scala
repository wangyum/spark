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
import org.apache.spark.memory.{MemoryConsumer, SparkOutOfMemoryError, TaskMemoryManager}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Ascending, Attribute, AttributeReference, Expression, SortOrder, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateOrdering
import org.apache.spark.sql.catalyst.util.{UnsafeRowKeyOperations, UnsafeRowUtils}
import org.apache.spark.sql.execution.{SortExecSorterHolder, UnsafeExternalRowSorter}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.internal.SQLConf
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
        new HashTop1LimitIterator(
          inputs.head,
          childOutput,
          partitionSpec,
          orderSpec,
          tc,
          maxBytes,
          minRows,
          minCompaction,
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
   * Always returns `0L`: the table holds the only surviving row of every key it has seen, so
   * freeing it on request would lose data, and the request arrives from inside another
   * consumer's `acquireExecutionMemory` call, where this iterator cannot emit rows. Like the hash
   * map of `HashAggregateExec`, the table only gives memory back when it is full (see
   * [[HashTop1LimitIterator]]), which is why the sorter it hands its rows to needs a reserve.
   */
  override def spill(size: Long, trigger: MemoryConsumer): Long = 0L

  private val reservePages = new ArrayBuffer[MemoryBlock]()
  private var reservedBytes: Long = 0L
  // The smallest reserve to hold, and zero once it is released.
  private var minReserveBytes: Long = 0L

  /**
   * Holds back memory until [[releaseReserve]], so that the sorter a full table moves its rows to
   * can still get memory when the table has taken everything else this task can get: at least
   * `bytes`, and an eighth of what the table holds as it grows, so that the sorter spills about
   * eight times at most to take the table in, instead of once per few MB of a table that has
   * grown to many GB, which would leave as many files to open together when merging them. Does
   * nothing for the part of it that is not available.
   */
  def reserve(bytes: Long): Unit = {
    minReserveBytes = bytes
    addReserve(bytes)
  }

  private def addReserve(bytes: Long): Unit = {
    val page = tryAllocatePage(bytes, bytes, growReserve = false)
    if (page != null) {
      reservePages += page
      reservedBytes += page.size()
    }
  }

  private def growReserve(): Unit = {
    if (minReserveBytes > 0L) {
      val target = math.max(minReserveBytes, (getUsed - reservedBytes) / RESERVE_FRACTION)
      if (target - reservedBytes >= RESERVE_STEP_BYTES) {
        addReserve(target - reservedBytes)
      }
    }
  }

  def releaseReserve(): Unit = {
    if (reservedBytes > 0L || minReserveBytes > 0L) {
      reservePages.foreach(freePage)
      reservePages.clear()
      reservedBytes = 0L
      minReserveBytes = 0L
    }
  }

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

  private def tryAllocatePage(
      desiredSize: Long,
      minRequired: Long,
      growReserve: Boolean = true): MemoryBlock = {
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
    if (growReserve) {
      this.growReserve()
    }
    page
  }
}

private[window] object TungstenTop1Arena {
  private val INITIAL_DATA_PAGE_SIZE: Long = 64L * 1024L
  private val MAX_DATA_PAGE_SIZE: Long = 4L * 1024L * 1024L
  private val MAX_DATA_PAGES: Int = 1024
  // The reserve is this fraction of the table, and grows by at least this much at a time.
  private val RESERVE_FRACTION: Long = 8L
  private val RESERVE_STEP_BYTES: Long = 4L * 1024L * 1024L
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
 * Rows are folded into a bounded hash map that keeps the best row per partition key. When the map
 * is full, its surviving rows move to an [[UnsafeExternalRowSorter]] (which spills to disk under
 * memory pressure) and hashing continues in a fresh map. At the end of the input the sorter's
 * output is reduced to the first row per key, exactly as the sort-based `Partial` mode does, so a
 * task whose keys do not fit in the memory it can get still deduplicates across epochs. If the
 * map never fills, its rows, one per key, are only sorted by key, which is much less work than
 * sorting all the input rows as the sort-based plan does, and the key order compresses better
 * in the shuffle and is cheaper for the final stage to sort. If the sorter cannot get memory
 * either, the rest of the full map is emitted downstream, where the final stage reduces it.
 *
 * Hashing is adaptive in the way `TungstenAggregationIterator` is: every `minRows` rows, the
 * compaction of the most recent `minRows`-row window (rows per new distinct key) is compared with
 * `minCompaction`. A window below it is tolerated while its ratio keeps rising over the last few
 * windows' (see `recentRatios`), because a key space wider than `minRows` looks ineffective
 * at first; otherwise the remaining rows bypass the map and are passed through, and the final
 * stage reduces them. Every `reprobeRows` pass-through rows hashing gets another chance.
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
    numOutputRows: SQLMetric,
    numFlushes: SQLMetric,
    numPassthroughRows: SQLMetric,
    peakMemory: SQLMetric)
  extends Iterator[InternalRow] {

  import HashTop1LimitIterator._

  private val arena = new TungstenTop1Arena(taskContext.taskMemoryManager(), maxBytes, peakMemory)
  private val map: Top1HashMap = createMap(arena, partitionSpec, orderSpec, output, maxBytes)
  private val emitRow = new UnsafeRow(output.length)

  // The sorter a full table moves its rows to, and whatever consumes the rows we emit (such as the
  // shuffle writer), each need a first page, which may be all the memory left once the table has
  // grown. Hold some back until the first overflow or the first row that leaves the table.
  arena.reserve(SORTER_RESERVE_BYTES)

  taskContext.addTaskCompletionListener[Unit](_ => close())

  // Rows processed in the current epoch (since iterator start, or since the map last filled up).
  private var processedRows: Long = 0L
  // The processed-row count at which the compaction ratio is evaluated next.
  private var nextCheckRow: Long = minRows
  // The epoch's entry count at its last periodic check, to count the keys the next window adds.
  private var checkEntries: Long = 0L
  // The window size `reprobeRows` is derived from; at least one row when `minRows = 0`.
  private val flushCheckMinRows: Long = math.max(minRows, 1L)
  // The ratios of the last periodic windows that fell short of `minCompaction`, in a ring of
  // `RATIO_LAG` slots, and how many such windows there have been in a row. A window below
  // `minCompaction` is only bypassed if its ratio also fails to rise over that of the window
  // `RATIO_LAG` windows earlier: for a key space wider than `minRows` the first windows look as
  // ineffective as unbounded keys would, but their ratio keeps rising (the rate of new keys
  // declines as more of the space is seen), while for unbounded keys it stays flat. It is not
  // compared with the previous window, as the number of new keys in a window is random and the
  // rise from one window to the next can be smaller than that noise on a wide key space.
  private val recentRatios = new Array[Double](RATIO_LAG)
  private var numRecentRatios: Int = 0

  // Resets the epoch-scoped counters above, both when the map fills up and a new epoch starts and
  // when a re-probe gives hashing another chance. `bypass` and `passthroughRowsSinceProbe` are
  // managed by the call sites.
  private def resetEpochCounters(): Unit = {
    processedRows = 0L
    nextCheckRow = minRows
    checkEntries = 0L
    numRecentRatios = 0
  }

  // Rows retained per entry over the window being judged; `Double.PositiveInfinity` when the
  // window added no new entries at all (the best possible outcome, never "ineffective").
  private def windowRatio(rows: Long, entries: Long): Double =
    if (entries <= 0L) Double.PositiveInfinity else rows.toDouble / entries.toDouble

  // Once bypassed, re-probe hashing every this many pass-through rows (200 windows, as Trino's
  // PartialAggregationController does), in case the key distribution turns favorable later in
  // the partition. Saturates instead of overflowing, since `minRows` has no upper bound.
  private val reprobeRows: Long =
    try {
      Math.multiplyExact(flushCheckMinRows, 200L)
    } catch {
      case _: ArithmeticException => Long.MaxValue
    }
  private var passthroughRowsSinceProbe: Long = 0L

  private var bypass: Boolean = false
  // Set once a full map turned out to collapse too few rows to pay for hashing them: the rest of
  // the input goes straight to the sorter, which is what the sort-based plan would do anyway.
  private var direct: Boolean = false
  private var flushing: Boolean = false
  // Whether the rows of the table being flushed were not reduced by a sorter, because it could not
  // get memory: they count as pass-through rows.
  private var unreducedFlush: Boolean = false
  private var pendingRow: UnsafeRow = _
  private var nextToEmit: UnsafeRow = _
  private var closed: Boolean = false

  // Receives the surviving rows of every full map; created on the first overflow.
  private var sorterHolder: SortExecSorterHolder = _
  private var sorter: UnsafeExternalRowSorter = _
  private var sortedOut: Iterator[InternalRow] = _

  // `keyOnly`: the sorter takes the rows of a single table, one per key, so it only has to group
  // them by key and not to order the rows of a key.
  private def drainMapToSorter(keyOnly: Boolean = false): Unit = {
    map.resetFlush()
    // Whether `emitRow` holds a row the sorter did not take.
    var inFlight = false
    try {
      if (sorter == null) {
        arena.releaseReserve()
        val sortOrder = partitionSpec.map(SortOrder(_, Ascending)) ++
          (if (keyOnly) Nil else orderSpec)
        sorterHolder = new SortExecSorterHolder(sortOrder, output, SQLConf.get.enableRadixSort, 0)
        sorter = sorterHolder.createSorter()
      }
      while (map.nextFlushedRow(emitRow)) {
        inFlight = true
        sorter.insertRow(emitRow)
        inFlight = false
      }
      map.freeAll()
    } catch {
      case _: SparkOutOfMemoryError =>
        // The table may hold all the memory this task can get, leaving none for the sorter. A
        // partial result may hold several rows per key, so emit what is left of the table
        // downstream instead of failing the task; the final stage reduces the duplicates.
        if (sorter == null && sorterHolder != null) {
          sorterHolder.cleanupResources()
          sorterHolder = null
        }
        if (inFlight) {
          nextToEmit = emitRow
        }
        flushing = true
        unreducedFlush = true
    }
  }

  // `keyOnly`: the sorter holds the rows of one table only, so there is one row per key already.
  private def startSortedOutput(keyOnly: Boolean = false): Unit = {
    if (keyOnly) {
      sortedOut = sorter.sort()
    } else {
      val dummy = new SQLMetric("sum")
      sortedOut = new GroupedLimitIterator(
        sorter.sort(), output, partitionSpec, SimpleLimitIterator(_, 1, dummy))
    }
  }

  // True while rows are passed straight through from the input, so `hasNext` and `next` can skip
  // the state machine in `advance`: nothing else is waiting to be emitted.
  private def passingThrough: Boolean = {
    bypass && sortedOut == null && !flushing && pendingRow == null && !closed &&
      passthroughRowsSinceProbe < reprobeRows
  }

  override def hasNext: Boolean = {
    if (nextToEmit != null) {
      return true
    }
    if (closed) {
      return false
    }
    if (passingThrough && input.hasNext) {
      return true
    }
    advance()
    nextToEmit != null
  }

  override def next(): InternalRow = {
    if (nextToEmit == null && passingThrough) {
      arena.releaseReserve()
      val row = input.next()
      passthroughRowsSinceProbe += 1
      if (numPassthroughRows != null) {
        numPassthroughRows += 1
      }
      if (numOutputRows != null) {
        numOutputRows += 1
      }
      return row
    }
    if (!hasNext) {
      throw new NoSuchElementException
    }
    // A row is about to leave while the table may still hold all its memory, so whatever consumes
    // it (such as the shuffle writer) needs the reserve to get its first page.
    arena.releaseReserve()
    val res = nextToEmit
    nextToEmit = null
    if (numOutputRows != null) {
      numOutputRows += 1
    }
    res
  }

  private def advance(): Unit = {
    while (nextToEmit == null && !closed) {
      if (sortedOut != null) {
        if (sortedOut.hasNext) {
          nextToEmit = sortedOut.next().asInstanceOf[UnsafeRow]
        } else {
          sortedOut = null
          sorterHolder.cleanupResources()
          sorter = null
          sorterHolder = null
          if (!bypass && !flushing) {
            close()
          }
        }
      } else if (flushing) {
        if (map.nextFlushedRow(emitRow)) {
          nextToEmit = emitRow
          if (unreducedFlush && numPassthroughRows != null) {
            numPassthroughRows += 1
          }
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
    unreducedFlush = false
    map.freeAll()
    if (pendingRow == null && !input.hasNext) {
      close()
    }
  }

  private def fillBatch(): Unit = {
    if (direct) {
      var row: UnsafeRow = null
      try {
        while (pendingRow != null || input.hasNext) {
          row = if (pendingRow != null) pendingRow else input.next().asInstanceOf[UnsafeRow]
          sorter.insertRow(row)
          pendingRow = null
          row = null
        }
      } catch {
        case _: SparkOutOfMemoryError =>
          // The sorter cannot grow and cannot spill enough: reduce and emit what it holds, then
          // pass the remaining rows through, as for a bypass that starts with a sorter in use.
          if (row != null && pendingRow == null) {
            pendingRow = row.copy()
          }
          direct = false
          bypass = true
          passthroughRowsSinceProbe = 0L
      }
      startSortedOutput()
      return
    }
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
        // The map is full: move its rows to the sorter and keep hashing in a fresh map. The
        // sorter keeps deduplicating across epochs, so a low ratio in one epoch is not a reason
        // to stop; the periodic check below is what detects keys that never repeat.
        pendingRow = row.copy()
        if (numFlushes != null) {
          numFlushes += 1
        }
        val epochRatio = windowRatio(processedRows, entries)
        drainMapToSorter()
        // Hashing only pays if it keeps well under half of the rows from reaching the sorter;
        // a table that is too small for the key space does not, however many times it is refilled.
        if (!flushing && sorter != null && epochRatio < OVERFLOW_MIN_RATIO) {
          direct = true
        }
        resetEpochCounters()
        return
      }
      processedRows += 1L
      // Periodic check: if the hash map is not collapsing enough rows over the most recent
      // `minRows`-row window, and that window's own ratio isn't at least an improvement on that
      // of the ineffective window `RATIO_LAG` windows earlier (see `recentRatios`), bypass it for
      // the rest of the input.
      if (input.hasNext && processedRows == nextCheckRow) {
        val ratio = windowRatio(minRows, map.numEntries - checkEntries)
        val effective = ratio >= minCompaction
        val slot = numRecentRatios % RATIO_LAG
        val improving = numRecentRatios < RATIO_LAG || ratio > recentRatios(slot)
        if (effective) {
          numRecentRatios = 0
        } else {
          recentRatios(slot) = ratio
          numRecentRatios += 1
        }
        if (effective || improving) {
          nextCheckRow += minRows
          checkEntries = map.numEntries
        } else {
          bypass = true
          if (sorter != null) {
            // Rows already moved to the sorter must still be reduced and emitted first.
            drainMapToSorter()
            startSortedOutput()
          } else if (map.numEntries > 0) {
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
    if (sorter != null) {
      drainMapToSorter()
      startSortedOutput()
    } else if (map.numEntries > 0) {
      // Emitted in key order, which compresses better in the shuffle and is cheaper for the final
      // stage to sort than the table's hash order: on a 1B-row string-key table the unsorted
      // output wrote twice the shuffle bytes and used more CPU than the sort-based plan.
      drainMapToSorter(keyOnly = true)
      if (sorter != null) {
        startSortedOutput(keyOnly = true)
      }
    } else {
      close()
    }
  }

  private def close(): Unit = {
    if (!closed) {
      closed = true
      pendingRow = null
      nextToEmit = null
      sortedOut = null
      if (sorterHolder != null) {
        sorterHolder.cleanupResources()
        sorterHolder = null
        sorter = null
      }
      map.freeAll()
      arena.releaseReserve()
    }
  }
}

private[window] object HashTop1LimitIterator {
  private val INITIAL_CAPACITY: Int = 1024
  // Enough for the sorter's pointer array and a first page of a few MB; it makes do with a
  // partial page, and spills itself when it later needs more than the table leaves it.
  private val SORTER_RESERVE_BYTES: Long = 5L << 20
  // How many windows earlier the window that fell short of `minCompaction` is compared with.
  private val RATIO_LAG: Int = 3
  // Rows per entry a full map must have collapsed for the next epoch to keep hashing.
  private val OVERFLOW_MIN_RATIO: Double = 2.0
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
