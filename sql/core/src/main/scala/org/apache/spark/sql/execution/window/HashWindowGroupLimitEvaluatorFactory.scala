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
import org.apache.spark.sql.catalyst.expressions.{Ascending, Attribute, BindReferences, BoundReference, Expression, SortOrder, SortPrefix, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateOrdering
import org.apache.spark.sql.catalyst.util.{UnsafeRowKeyOperations, UnsafeRowUtils}
import org.apache.spark.sql.execution.{SortExecSorterHolder, SortPrefixUtils, UnsafeExternalRowSorter}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BooleanType, ByteType, DateType, DayTimeIntervalType, DoubleType, FloatType, IntegerType, LongType, ShortType, StructField, StructType, TimestampNTZType, TimestampType, TimeType, YearMonthIntervalType}
import org.apache.spark.unsafe.Platform
import org.apache.spark.unsafe.array.ByteArrayMethods
import org.apache.spark.unsafe.map.BytesToBytesMap
import org.apache.spark.unsafe.memory.MemoryBlock
import org.apache.spark.util.collection.unsafe.sort.PrefixComparator
import org.apache.spark.util.collection.unsafe.sort.PrefixComparators.DoublePrefixComparator

/**
 * Partition evaluator factory for hash-based [[PartialHash]] and [[FinalHash]] top-1
 * [[WindowGroupLimitExec]] (`RowNumber`, `limit = 1`, non-empty `partitionSpec`).
 *
 * Uses an unmodified [[BytesToBytesMap]] with fixed-width 16-byte values
 * `[winnerRowAddr: Long, orderPrefix: Long]` pointing into a compactable Tungsten [[RowArena]].
 * Keeping the map values fixed-width avoids any mutation of [[BytesToBytesMap]] while enabling:
 *  - zero-arena-touch fast rejection/replacement via Spark's monotonic [[SortPrefix]],
 *  - in-place updates when the new winner fits in the existing slot,
 *  - in-memory arena compaction to reclaim dead rows on monotonic worst-case inputs without
 *    spilling, and
 *  - spill-capable sort fallback via [[UnsafeExternalRowSorter]] for both partial and final modes.
 */
private[window] class HashWindowGroupLimitEvaluatorFactory(
    partitionSpec: Seq[Expression],
    orderSpec: Seq[SortOrder],
    childOutput: Seq[Attribute],
    isPartial: Boolean,
    adaptivePartialEnabled: Boolean,
    minRows: Long,
    minCompaction: Double,
    minCompactionToSpill: Double,
    sortedPartialOutput: Boolean,
    testMaxBytes: Long,
    numOutputRows: SQLMetric,
    peakMemory: SQLMetric,
    spillSize: SQLMetric,
    numTasksFallBacked: SQLMetric,
    numPassthroughRows: SQLMetric)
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
          isPartial,
          adaptivePartialEnabled,
          minRows,
          minCompaction,
          minCompactionToSpill,
          sortedPartialOutput,
          testMaxBytes,
          tc,
          numOutputRows,
          peakMemory,
          spillSize,
          numTasksFallBacked,
          numPassthroughRows)
      }
    }
  }
}

/**
 * Extracts a monotonic 64-bit sort prefix for `orderSpec.head` using Spark's [[SortPrefix]] and
 * [[SortPrefixUtils.getPrefixComparator]]. Because the prefix is monotonic with null extremes,
 * `comparator.compare(newPrefix, bestPrefix)` strictly decides `< 0` (new row wins) and `> 0`
 * (new row loses) without touching the winning row stored in [[RowArena]]; only `== 0` falls back
 * to full [[GenerateOrdering]] comparison.
 */
private[window] final class OrderPrefixExtractor(
    orderSpec: Seq[SortOrder],
    output: Seq[Attribute]) {

  private val boundFirst: SortOrder = BindReferences.bindReference(orderSpec.head, output)
  val comparator: PrefixComparator = SortPrefixUtils.getPrefixComparator(boundFirst)
  val hasPrefix: Boolean = comparator.compare(0L, 1L) != 0

  private val prefixExpr: SortPrefix = SortPrefix(boundFirst)
  private val nullVal: Long = prefixExpr.nullValue

  // Direct UnsafeRow field read for common AttributeReference order keys to avoid UnsafeProjection
  // overhead on the per-row hot path.
  private val directExtractor: UnsafeRow => Long = if (!hasPrefix) {
    null
  } else {
    boundFirst.child match {
      case BoundReference(ord, dataType, nullable) =>
        dataType match {
          case BooleanType =>
            (r: UnsafeRow) =>
              if (nullable && r.isNullAt(ord)) nullVal else if (r.getBoolean(ord)) 1L else 0L
          case ByteType =>
            (r: UnsafeRow) => if (nullable && r.isNullAt(ord)) nullVal else r.getByte(ord).toLong
          case ShortType =>
            (r: UnsafeRow) => if (nullable && r.isNullAt(ord)) nullVal else r.getShort(ord).toLong
          case IntegerType | DateType | _: YearMonthIntervalType =>
            (r: UnsafeRow) => if (nullable && r.isNullAt(ord)) nullVal else r.getInt(ord).toLong
          case LongType | TimestampType | TimestampNTZType | _: TimeType |
              _: DayTimeIntervalType =>
            (r: UnsafeRow) => if (nullable && r.isNullAt(ord)) nullVal else r.getLong(ord)
          case FloatType =>
            (r: UnsafeRow) =>
              if (nullable && r.isNullAt(ord)) {
                nullVal
              } else {
                DoublePrefixComparator.computePrefix(r.getFloat(ord).toDouble)
              }
          case DoubleType =>
            (r: UnsafeRow) =>
              if (nullable && r.isNullAt(ord)) {
                nullVal
              } else {
                DoublePrefixComparator.computePrefix(r.getDouble(ord))
              }
          case _ => null
        }
      case _ => null
    }
  }

  private lazy val fallbackProj: UnsafeProjection = UnsafeProjection.create(Seq(prefixExpr))

  def computePrefix(row: UnsafeRow): Long = {
    if (!hasPrefix) {
      0L
    } else if (directExtractor != null) {
      directExtractor(row)
    } else {
      val p = fallbackProj.apply(row)
      if (p.isNullAt(0)) nullVal else p.getLong(0)
    }
  }
}

/**
 * Paged Tungsten [[MemoryConsumer]] arena storing surviving winner [[UnsafeRow]]s for
 * [[HashTop1Map]]. Supports both ON_HEAP and OFF_HEAP modes with zero per-row heap allocation.
 *
 * Page layout:
 *  - First 8 bytes of every page are left unused so `encodePageNumberAndOffset` is never `0L`.
 *  - Each record is 8-byte aligned: `[4B allocSize][4B rowSize][rowBytes (padded to 8B)]`.
 *  - `updateRow` overwrites in place whenever `newRowSize <= allocSize`; otherwise it appends a
 *    new record and tracks the replaced record's bytes in `deadBytes`.
 *  - `compact` migrates all live rows referenced by the map into fresh pages and frees old pages,
 *    reclaiming dead space in memory (e.g., on monotonic inputs) without triggering a disk spill.
 */
private[window] final class RowArena(
    tmm: TaskMemoryManager,
    maxBytes: Long,
    mapBytesUsed: () => Long)
  extends MemoryConsumer(tmm, tmm.getTungstenMemoryMode) {

  import RowArena._

  private val dataPages = new ArrayBuffer[MemoryBlock]()
  private val maxDataPageSize: Long =
    math.min(maxBytes, math.min(MAX_DATA_PAGE_SIZE, tmm.pageSizeBytes()))
  private val initialPageSize: Long = if (maxBytes == Long.MaxValue) {
    math.min(INITIAL_DATA_PAGE_SIZE, maxDataPageSize)
  } else {
    math.min(INITIAL_DATA_PAGE_SIZE, math.max(16L * 1024L, maxBytes / 8L))
  }
  private var nextDataPageSize: Long = initialPageSize
  private var currentPage: MemoryBlock = _
  private var pageCursor: Long = 0L
  private var pageEnd: Long = 0L

  private var liveBytes: Long = 0L
  private var deadBytes: Long = 0L
  private var peakBytes: Long = 0L

  private val proactiveCompactMinDeadBytes: Long =
    math.min(PROACTIVE_COMPACT_MIN_DEAD_BYTES, math.max(32L * 1024L, maxBytes / 8L))

  override def spill(size: Long, trigger: MemoryConsumer): Long = 0L

  def getPeakBytes: Long = peakBytes

  def shouldCompact: Boolean = deadBytes > 0L && deadBytes >= liveBytes

  def shouldProactivelyCompact: Boolean =
    deadBytes >= proactiveCompactMinDeadBytes && deadBytes >= liveBytes

  def appendRow(row: UnsafeRow): Long = {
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
    liveBytes += recordBytes
    tmm.encodePageNumberAndOffset(page, offset)
  }

  def updateRow(oldAddr: Long, row: UnsafeRow): Long = {
    val oldBase = tmm.getPage(oldAddr)
    val oldOff = tmm.getOffsetInPage(oldAddr)
    val oldAllocSize = Platform.getInt(oldBase, oldOff)
    val rowSize = row.getSizeInBytes
    if (rowSize <= oldAllocSize) {
      Platform.putInt(oldBase, oldOff + 4L, rowSize)
      Platform.copyMemory(row.getBaseObject, row.getBaseOffset, oldBase, oldOff + 8L, rowSize)
      oldAddr
    } else {
      val newAddr = appendRow(row)
      if (newAddr != 0L) {
        val oldRecordBytes = 8L + oldAllocSize
        liveBytes -= oldRecordBytes
        deadBytes += oldRecordBytes
      }
      newAddr
    }
  }

  def markDead(addr: Long): Unit = {
    val base = tmm.getPage(addr)
    val off = tmm.getOffsetInPage(addr)
    val recBytes = 8L + Platform.getInt(base, off)
    liveBytes -= recBytes
    deadBytes += recBytes
  }

  def pointToRow(addr: Long, target: UnsafeRow): Unit = {
    val base = tmm.getPage(addr)
    val off = tmm.getOffsetInPage(addr)
    val rowSize = Platform.getInt(base, off + 4L)
    target.pointTo(base, off + 8L, rowSize)
  }

  /**
   * Migrates all live rows referenced by `map` into fresh pages, updates each entry's fixed-width
   * value address in place, and frees the old pages. If allocation fails mid-way, both old and
   * newly allocated pages are retained so every entry in `map` remains valid.
   */
  def compact(map: BytesToBytesMap): Boolean = {
    if (deadBytes == 0L || dataPages.isEmpty) {
      return false
    }
    val oldPages = dataPages.toArray
    val oldCurrentPage = currentPage
    val oldPageCursor = pageCursor
    val oldPageEnd = pageEnd

    val newPages = new ArrayBuffer[MemoryBlock]()
    var curPage: MemoryBlock = null
    var curCursor = 0L
    var curEnd = 0L
    var nextSize = math.max(initialPageSize, math.min(maxDataPageSize, liveBytes + 64L))
    var newAllocatedBytes = 0L
    var newLiveBytes = 0L
    var migratedOldBytes = 0L

    val iter = map.iterator()
    while (iter.hasNext) {
      val loc = iter.next()
      val valBase = loc.getValueBase
      val valOff = loc.getValueOffset
      val oldAddr = Platform.getLong(valBase, valOff)
      val oldBase = tmm.getPage(oldAddr)
      val oldOff = tmm.getOffsetInPage(oldAddr)
      val oldAllocSize = Platform.getInt(oldBase, oldOff)
      val rowSize = Platform.getInt(oldBase, oldOff + 4L)
      val allocSize = ByteArrayMethods.roundNumberOfBytesToNearestWord(rowSize)
      val recordBytes = 8L + allocSize

      if (curPage == null || curCursor + recordBytes > curEnd) {
        val minRequired = 8L + recordBytes
        val desired = math.max(minRequired, nextSize)
        val page = tryAllocateCompactionPage(
          desired, minRequired, oldPages.length + newPages.length, newAllocatedBytes)
        if (page == null) {
          // Retain both old and newly allocated pages so every map entry stays valid.
          dataPages ++= newPages
          if (curPage != null) {
            currentPage = curPage
            pageCursor = curCursor
            pageEnd = curEnd
          } else {
            currentPage = oldCurrentPage
            pageCursor = oldPageCursor
            pageEnd = oldPageEnd
          }
          liveBytes = liveBytes - migratedOldBytes + newLiveBytes
          deadBytes += migratedOldBytes
          return false
        }
        newPages += page
        newAllocatedBytes += page.size()
        curPage = page
        curCursor = page.getBaseOffset + 8L
        curEnd = page.getBaseOffset + page.size()
        nextSize = math.min(maxDataPageSize, nextSize * 2L)
      }

      val dstBase = curPage.getBaseObject
      val dstOff = curCursor
      Platform.putInt(dstBase, dstOff, allocSize)
      Platform.putInt(dstBase, dstOff + 4L, rowSize)
      Platform.copyMemory(oldBase, oldOff + 8L, dstBase, dstOff + 8L, rowSize)
      curCursor += recordBytes
      Platform.putLong(valBase, valOff, tmm.encodePageNumberAndOffset(curPage, dstOff))
      newLiveBytes += recordBytes
      migratedOldBytes += 8L + oldAllocSize
    }

    oldPages.foreach(freePage)
    dataPages.clear()
    dataPages ++= newPages
    currentPage = curPage
    pageCursor = curCursor
    pageEnd = curEnd
    nextDataPageSize = math.min(maxDataPageSize, math.max(initialPageSize, nextSize))
    liveBytes = newLiveBytes
    deadBytes = 0L
    true
  }

  def freeAll(): Unit = {
    dataPages.foreach(freePage)
    dataPages.clear()
    currentPage = null
    pageCursor = 0L
    pageEnd = 0L
    liveBytes = 0L
    deadBytes = 0L
  }

  private def allocateRecord(recordBytes: Long): Long = {
    if (currentPage == null || pageCursor + recordBytes > pageEnd) {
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
    if (dataPages.length >= MAX_DATA_PAGES ||
        minRequired > TaskMemoryManager.MAXIMUM_PAGE_SIZE_BYTES) {
      return null
    }
    val totalUsed = getUsed + mapBytesUsed()
    val remaining = if (maxBytes == Long.MaxValue) Long.MaxValue else maxBytes - totalUsed
    if (remaining < minRequired) {
      return null
    }
    val capped = math.min(
      desiredSize,
      math.min(remaining, TaskMemoryManager.MAXIMUM_PAGE_SIZE_BYTES))
    allocateBlock(capped, minRequired)
  }

  private def tryAllocateCompactionPage(
      desiredSize: Long,
      minRequired: Long,
      totalPageCount: Int,
      newAllocatedBytes: Long): MemoryBlock = {
    if (totalPageCount >= MAX_DATA_PAGES ||
        minRequired > TaskMemoryManager.MAXIMUM_PAGE_SIZE_BYTES) {
      return null
    }
    // Post-compaction memory will be `mapBytesUsed() + newAllocatedBytes` once old pages are freed,
    // so check the cap against the post-compaction footprint rather than old + new combined.
    val remaining = if (maxBytes == Long.MaxValue) {
      Long.MaxValue
    } else {
      maxBytes - (mapBytesUsed() + newAllocatedBytes)
    }
    if (remaining < minRequired) {
      return null
    }
    val capped = math.min(
      desiredSize,
      math.min(remaining, TaskMemoryManager.MAXIMUM_PAGE_SIZE_BYTES))
    allocateBlock(capped, minRequired)
  }

  private def allocateBlock(size: Long, minRequired: Long): MemoryBlock = {
    try {
      val page = allocatePage(size, minRequired)
      val nowUsed = getUsed
      if (nowUsed > peakBytes) {
        peakBytes = nowUsed
      }
      page
    } catch {
      case _: SparkOutOfMemoryError => null
    }
  }
}

private[window] object RowArena {
  private val INITIAL_DATA_PAGE_SIZE: Long = 64L * 1024L
  private val MAX_DATA_PAGE_SIZE: Long = 4L * 1024L * 1024L
  private val MAX_DATA_PAGES: Int = 1024
  private val PROACTIVE_COMPACT_MIN_DEAD_BYTES: Long = 1024L * 1024L
}

/**
 * Fixed-width top-1 map built directly on an unmodified [[BytesToBytesMap]] and [[RowArena]].
 * Each map entry stores a 16-byte value `[valAddr: Long, orderPrefix: Long]`.
 */
private[window] final class HashTop1Map(
    tmm: TaskMemoryManager,
    keyProjection: UnsafeProjection,
    keyOperations: UnsafeRowKeyOperations,
    prefixExtractor: OrderPrefixExtractor,
    ordering: Ordering[InternalRow],
    numOutputFields: Int,
    maxBytes: Long) {

  private val initialCapacity: Int = {
    val cap = if (maxBytes == Long.MaxValue) {
      4096
    } else {
      math.max(64, math.min(4096, (maxBytes / 256L).toInt))
    }
    math.max(64, Integer.highestOneBit(cap))
  }

  private val mapPageSize: Long = if (maxBytes == Long.MaxValue) {
    tmm.pageSizeBytes()
  } else {
    math.min(tmm.pageSizeBytes(), math.max(16L * 1024L, maxBytes / 8L))
  }

  private val map = new BytesToBytesMap(tmm, initialCapacity, mapPageSize, keyOperations)
  private val arena = new RowArena(tmm, maxBytes, () => map.getTotalMemoryConsumption)
  private val valueBuf = new Array[Long](2)
  private val bestRow = new UnsafeRow(numOutputFields)
  private var peakBytes: Long = totalMemoryUsed

  def numKeys: Int = map.numKeys()

  def totalMemoryUsed: Long = map.getTotalMemoryConsumption + arena.getUsed

  def peakMemoryUsed: Long = {
    val cur = totalMemoryUsed
    if (cur > peakBytes) {
      peakBytes = cur
    }
    math.max(peakBytes, map.getPeakMemoryUsedBytes + arena.getPeakBytes)
  }

  /**
   * Inserts or updates the winning row for `row`'s partition key.
   * Returns `false` if memory could not be acquired (after attempting arena compaction).
   */
  def insertOrUpdate(row: UnsafeRow): Boolean = {
    val key = keyProjection.apply(row)
    val loc = if (keyOperations == null) {
      map.lookup(key.getBaseObject, key.getBaseOffset, key.getSizeInBytes, key.hashCode())
    } else {
      map.lookup(key.getBaseObject, key.getBaseOffset, key.getSizeInBytes)
    }
    val newPrefix = prefixExtractor.computePrefix(row)

    if (!loc.isDefined) {
      if (maxBytes != Long.MaxValue && totalMemoryUsed > maxBytes) {
        if (!arena.shouldCompact || !arena.compact(map) || totalMemoryUsed > maxBytes) {
          return false
        }
      }
      var valAddr = arena.appendRow(row)
      if (valAddr == 0L) {
        if (arena.shouldCompact && arena.compact(map)) {
          valAddr = arena.appendRow(row)
        }
        if (valAddr == 0L) {
          return false
        }
      }
      valueBuf(0) = valAddr
      valueBuf(1) = newPrefix
      if (!loc.append(
          key.getBaseObject, key.getBaseOffset, key.getSizeInBytes,
          valueBuf, Platform.LONG_ARRAY_OFFSET, 16)) {
        arena.markDead(valAddr)
        return false
      }
      updatePeak()
      true
    } else {
      val valBase = loc.getValueBase
      val valOff = loc.getValueOffset
      val bestPrefix = Platform.getLong(valBase, valOff + 8L)
      val prefixCmp = if (prefixExtractor.hasPrefix) {
        prefixExtractor.comparator.compare(newPrefix, bestPrefix)
      } else {
        0
      }
      if (prefixCmp > 0) {
        return true
      }
      val oldAddr = Platform.getLong(valBase, valOff)
      if (prefixCmp == 0) {
        arena.pointToRow(oldAddr, bestRow)
        if (ordering.compare(row, bestRow) >= 0) {
          return true
        }
      }
      var newAddr = arena.updateRow(oldAddr, row)
      if (newAddr == 0L) {
        if (arena.shouldCompact && arena.compact(map)) {
          val compactedAddr = Platform.getLong(valBase, valOff)
          newAddr = arena.updateRow(compactedAddr, row)
        }
        if (newAddr == 0L) {
          return false
        }
      }
      Platform.putLong(valBase, valOff, newAddr)
      Platform.putLong(valBase, valOff + 8L, newPrefix)
      if (arena.shouldProactivelyCompact) {
        arena.compact(map)
      }
      updatePeak()
      true
    }
  }

  /**
   * Destructively iterates over all surviving winner rows, freeing the map's pointer array
   * immediately and releasing map pages as they are consumed. Caller must call [[freeAll]] when
   * done (or on close) to release the [[RowArena]] pages.
   */
  def destructiveRowIterator(): Iterator[UnsafeRow] = {
    updatePeak()
    val iter = map.destructiveIterator()
    val emitRow = new UnsafeRow(numOutputFields)
    new Iterator[UnsafeRow] {
      override def hasNext: Boolean = iter.hasNext
      override def next(): UnsafeRow = {
        val loc = iter.next()
        val valAddr = Platform.getLong(loc.getValueBase, loc.getValueOffset)
        arena.pointToRow(valAddr, emitRow)
        emitRow
      }
    }
  }

  def freeAll(): Unit = {
    updatePeak()
    map.free()
    arena.freeAll()
  }

  private def updatePeak(): Unit = {
    val cur = totalMemoryUsed
    if (cur > peakBytes) {
      peakBytes = cur
    }
  }
}

/**
 * Emits the first row of each semantic partition group from an iterator already sorted by
 * `partitionSpec ++ orderSpec`. Unlike [[GroupedLimitIterator]], this supports semantic key
 * equality via [[UnsafeRowKeyOperations]] (e.g. collated strings) and avoids per-row copies.
 */
private[window] final class Top1SortedMergeIterator(
    sortedInput: Iterator[InternalRow],
    output: Seq[Attribute],
    partitionSpec: Seq[Expression],
    keyOperations: UnsafeRowKeyOperations)
  extends Iterator[InternalRow] {

  private val grouping = UnsafeProjection.create(partitionSpec, output)
  private var currentGroup: UnsafeRow = _
  private var nextRow: UnsafeRow = _
  private var rowReady: Boolean = false

  private def keysEqual(a: UnsafeRow, b: UnsafeRow): Boolean = {
    if (keyOperations == null) a == b else keyOperations.areEqual(a, b)
  }

  private def positionNextGroup(): Unit = {
    while (!rowReady && sortedInput.hasNext) {
      val row = sortedInput.next().asInstanceOf[UnsafeRow]
      val group = grouping.apply(row)
      if (currentGroup == null || !keysEqual(group, currentGroup)) {
        currentGroup = group.copy()
        nextRow = row
        rowReady = true
      }
    }
  }

  override def hasNext: Boolean = {
    if (!rowReady) {
      positionNextGroup()
    }
    rowReady
  }

  override def next(): InternalRow = {
    if (!hasNext) {
      throw new NoSuchElementException
    }
    rowReady = false
    nextRow
  }
}

/**
 * Unified iterator for hash-based [[PartialHash]] and [[FinalHash]] top-1 `WindowGroupLimitExec`.
 */
private[window] final class HashTop1LimitIterator(
    input: Iterator[InternalRow],
    output: Seq[Attribute],
    partitionSpec: Seq[Expression],
    orderSpec: Seq[SortOrder],
    isPartial: Boolean,
    adaptivePartialEnabled: Boolean,
    minRows: Long,
    minCompaction: Double,
    minCompactionToSpill: Double,
    sortedPartialOutput: Boolean,
    testMaxBytes: Long,
    taskContext: TaskContext,
    numOutputRows: SQLMetric,
    peakMemory: SQLMetric,
    spillSize: SQLMetric,
    numTasksFallBacked: SQLMetric,
    numPassthroughRows: SQLMetric)
  extends Iterator[InternalRow] {

  private val tmm = taskContext.taskMemoryManager()
  private val keySchema = StructType(partitionSpec.zipWithIndex.map { case (e, i) =>
    StructField(s"k$i", e.dataType, e.nullable)
  })
  private val keyProjection = UnsafeProjection.create(partitionSpec, output)
  private val keyOperations: UnsafeRowKeyOperations =
    if (UnsafeRowUtils.isBinaryStable(keySchema)) null else new UnsafeRowKeyOperations(keySchema)
  private val prefixExtractor = new OrderPrefixExtractor(orderSpec, output)
  private val ordering = GenerateOrdering.generate(orderSpec, output)
  private val enableRadixSort = SQLConf.get.enableRadixSort

  private var inputUnsafeProj: UnsafeProjection = _
  private var currentMap: HashTop1Map = _
  private var sorterHolder: SortExecSorterHolder = _
  private var sorter: UnsafeExternalRowSorter = _
  private var keySorterHolder: SortExecSorterHolder = _
  private var keySorter: UnsafeExternalRowSorter = _

  private var built = false
  private var closed = false
  private var metricsReported = false
  private var spilled = false
  private var peakMemoryBytes = 0L
  private var outputIter: Iterator[InternalRow] = Iterator.empty

  taskContext.addTaskCompletionListener[Unit](_ => close())

  private def toUnsafeRow(row: InternalRow): UnsafeRow = row match {
    case u: UnsafeRow => u
    case other =>
      if (inputUnsafeProj == null) {
        inputUnsafeProj = UnsafeProjection.create(output, output)
      }
      inputUnsafeProj.apply(other)
  }

  private def createMap(): HashTop1Map = {
    new HashTop1Map(
      tmm, keyProjection, keyOperations, prefixExtractor, ordering, output.length, testMaxBytes)
  }

  private def ensureSorter(): UnsafeExternalRowSorter = {
    if (sorter == null) {
      val sortOrder = partitionSpec.map(SortOrder(_, Ascending)) ++ orderSpec
      sorterHolder = new SortExecSorterHolder(sortOrder, output, enableRadixSort, 0)
      sorter = sorterHolder.createSorter()
    }
    sorter
  }

  private def recordMapPeak(): Unit = {
    if (currentMap != null) {
      peakMemoryBytes = math.max(peakMemoryBytes, currentMap.peakMemoryUsed)
    }
  }

  private def drainMapToSorter(): Unit = {
    if (currentMap != null) {
      recordMapPeak()
      if (currentMap.numKeys > 0) {
        val s = ensureSorter()
        val iter = currentMap.destructiveRowIterator()
        while (iter.hasNext) {
          s.insertRow(iter.next())
        }
      }
      currentMap.freeAll()
      currentMap = null
    }
  }

  private def shouldBypassPeriodically(processedRows: Long, keys: Int): Boolean = {
    processedRows < keys.toDouble * minCompaction
  }

  private def shouldBypassAtSpill(
      processedRows: Long,
      nextCheckRow: Long,
      windowKeys: Long,
      keys: Int): Boolean = {
    val spillCheckMinRows = math.max(minRows, 1L)
    if (processedRows < spillCheckMinRows) {
      false
    } else {
      val windowRows = math.max(0L, nextCheckRow - 2L * minRows)
      val recentRows = processedRows - windowRows
      val recentKeys = keys.toLong - windowKeys
      recentRows < recentKeys.toDouble * math.max(minCompaction, minCompactionToSpill)
    }
  }

  private def build(): Unit = {
    built = true
    if (!input.hasNext) {
      close()
      return
    }

    val adaptive = isPartial && adaptivePartialEnabled
    var processedRows = 0L
    var nextCheckRow = minRows
    var checkKeys = 0L
    var windowKeys = 0L
    var bypassed = false
    var pendingPassThroughRow: UnsafeRow = null
    var directToSorter = false

    try {
      currentMap = createMap()
    } catch {
      case _: SparkOutOfMemoryError =>
        directToSorter = true
    }

    while (!bypassed && input.hasNext) {
      val row = toUnsafeRow(input.next())
      if (directToSorter) {
        spilled = true
        ensureSorter().insertRow(row)
      } else if (currentMap.insertOrUpdate(row)) {
        processedRows += 1L
        if (adaptive && minRows > 0L && processedRows == nextCheckRow) {
          if (shouldBypassPeriodically(processedRows, currentMap.numKeys)) {
            bypassed = true
          } else {
            nextCheckRow += minRows
            windowKeys = checkKeys
            checkKeys = currentMap.numKeys.toLong
          }
        }
      } else if (adaptive &&
          shouldBypassAtSpill(processedRows, nextCheckRow, windowKeys, currentMap.numKeys)) {
        bypassed = true
        pendingPassThroughRow = row.copy()
      } else {
        // Live data exhausted memory: spill current map to external sorter and start a fresh epoch.
        spilled = true
        val hadEntries = currentMap.numKeys > 0
        drainMapToSorter()
        if (!hadEntries) {
          ensureSorter().insertRow(row)
          directToSorter = true
        } else {
          processedRows = 0L
          nextCheckRow = minRows
          checkKeys = 0L
          windowKeys = 0L
          try {
            currentMap = createMap()
            if (currentMap.insertOrUpdate(row)) {
              processedRows = 1L
            } else {
              currentMap.freeAll()
              currentMap = null
              ensureSorter().insertRow(row)
              directToSorter = true
            }
          } catch {
            case _: SparkOutOfMemoryError =>
              currentMap = null
              ensureSorter().insertRow(row)
              directToSorter = true
          }
        }
      }
    }

    if (bypassed) {
      outputIter = buildBypassOutput(pendingPassThroughRow)
    } else if (sorter != null) {
      drainMapToSorter()
      outputIter = new Top1SortedMergeIterator(
        sorter.sort(), output, partitionSpec, keyOperations)
    } else if (isPartial && sortedPartialOutput && currentMap != null && currentMap.numKeys > 0) {
      outputIter = buildKeySortedPartialOutput()
    } else if (currentMap != null && currentMap.numKeys > 0) {
      outputIter = mapDrainingIterator(currentMap)
    } else {
      close()
    }
  }

  private def mapDrainingIterator(mapToDrain: HashTop1Map): Iterator[InternalRow] = {
    val iter = mapToDrain.destructiveRowIterator()
    new Iterator[InternalRow] {
      override def hasNext: Boolean = {
        val more = iter.hasNext
        if (!more && currentMap != null) {
          recordMapPeak()
          currentMap.freeAll()
          currentMap = null
        }
        more
      }
      override def next(): InternalRow = iter.next()
    }
  }

  private def buildKeySortedPartialOutput(): Iterator[InternalRow] = {
    val mapToDrain = currentMap
    val iter = mapToDrain.destructiveRowIterator()
    var inserted = 0L
    var inFlight: UnsafeRow = null
    try {
      val keySortOrder = partitionSpec.map(SortOrder(_, Ascending))
      keySorterHolder = new SortExecSorterHolder(keySortOrder, output, enableRadixSort, 0)
      keySorter = keySorterHolder.createSorter()
      while (iter.hasNext) {
        inFlight = iter.next()
        keySorter.insertRow(inFlight)
        inFlight = null
        inserted += 1L
      }
      recordMapPeak()
      mapToDrain.freeAll()
      currentMap = null
      keySorter.sort()
    } catch {
      case _: SparkOutOfMemoryError =>
        // Graceful degradation: partial output order is an optimization, never fail the task.
        val parts = new ArrayBuffer[Iterator[InternalRow]]()
        if (inserted > 0L && keySorter != null) {
          parts += keySorter.sort()
        } else if (keySorterHolder != null) {
          keySorterHolder.cleanupResources()
          keySorterHolder = null
          keySorter = null
        }
        if (inFlight != null) {
          parts += Iterator.single(inFlight.copy())
        }
        parts += new Iterator[InternalRow] {
          override def hasNext: Boolean = {
            val more = iter.hasNext
            if (!more && currentMap != null) {
              recordMapPeak()
              currentMap.freeAll()
              currentMap = null
            }
            more
          }
          override def next(): InternalRow = iter.next()
        }
        parts.iterator.flatten
    }
  }

  private def buildBypassOutput(pendingRow: UnsafeRow): Iterator[InternalRow] = {
    val parts = new ArrayBuffer[Iterator[InternalRow]]()
    if (sorter != null) {
      parts += new Top1SortedMergeIterator(sorter.sort(), output, partitionSpec, keyOperations)
    }
    if (currentMap != null && currentMap.numKeys > 0) {
      parts += mapDrainingIterator(currentMap)
    } else if (currentMap != null) {
      recordMapPeak()
      currentMap.freeAll()
      currentMap = null
    }
    if (pendingRow != null) {
      parts += new Iterator[InternalRow] {
        private var done = false
        override def hasNext: Boolean = !done
        override def next(): InternalRow = {
          done = true
          if (numPassthroughRows != null) {
            numPassthroughRows += 1L
          }
          pendingRow
        }
      }
    }
    parts += new Iterator[InternalRow] {
      override def hasNext: Boolean = input.hasNext
      override def next(): InternalRow = {
        if (numPassthroughRows != null) {
          numPassthroughRows += 1L
        }
        toUnsafeRow(input.next())
      }
    }
    parts.iterator.flatten
  }

  override def hasNext: Boolean = {
    if (!built) {
      build()
    }
    if (closed) {
      return false
    }
    val more = outputIter.hasNext
    if (!more) {
      close()
    }
    more
  }

  override def next(): InternalRow = {
    if (!hasNext) {
      throw new NoSuchElementException
    }
    numOutputRows += 1L
    outputIter.next()
  }

  private def reportMetrics(): Unit = {
    if (!metricsReported) {
      metricsReported = true
      recordMapPeak()
      if (sorter != null) {
        peakMemoryBytes = math.max(peakMemoryBytes, sorter.getPeakMemoryUsage)
        spillSize.add(sorter.getSpillSize)
      }
      if (keySorter != null) {
        peakMemoryBytes = math.max(peakMemoryBytes, keySorter.getPeakMemoryUsage)
        spillSize.add(keySorter.getSpillSize)
      }
      if (peakMemoryBytes > 0L) {
        peakMemory.add(peakMemoryBytes)
        taskContext.taskMetrics().incPeakExecutionMemory(peakMemoryBytes)
      }
      if (spilled) {
        numTasksFallBacked += 1L
      }
    }
  }

  private def close(): Unit = {
    if (!closed) {
      closed = true
      reportMetrics()
      if (currentMap != null) {
        currentMap.freeAll()
        currentMap = null
      }
      if (sorterHolder != null) {
        sorterHolder.cleanupResources()
        sorterHolder = null
        sorter = null
      }
      if (keySorterHolder != null) {
        keySorterHolder.cleanupResources()
        keySorterHolder = null
        keySorter = null
      }
    }
  }
}
