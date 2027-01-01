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
import org.apache.spark.sql.catalyst.expressions.{Ascending, Attribute, BindReferences, Expression, RowOrdering, SortOrder, SortPrefix, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateOrdering
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.{UnsafeRowKeyOperations, UnsafeRowUtils}
import org.apache.spark.sql.execution.{SortPrefixUtils, UnsafeExternalRowSorter}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.{StructField, StructType}
import org.apache.spark.unsafe.Platform
import org.apache.spark.unsafe.array.ByteArrayMethods
import org.apache.spark.unsafe.map.BytesToBytesMap
import org.apache.spark.unsafe.memory.MemoryBlock

/**
 * Partition evaluator factory for hash-based [[PartialHash]] and [[FinalHash]] top-1
 * [[WindowGroupLimitExec]] (`RowNumber`, `limit = 1`, non-empty `partitionSpec`).
 *
 * Uses an unmodified [[BytesToBytesMap]] with fixed-width 16-byte values
 * `[winnerRowAddr: Long, orderPrefix: Long]` pointing into a compactable Tungsten [[RowArena]].
 */
private[window] class HashWindowGroupLimitEvaluatorFactory(
    partitionSpec: Seq[Expression],
    orderSpec: Seq[SortOrder],
    childOutput: Seq[Attribute],
    isPartial: Boolean,
    adaptivePartialEnabled: Boolean,
    minRows: Long,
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
          inputs.head, childOutput, partitionSpec, orderSpec, isPartial, adaptivePartialEnabled,
          minRows, testMaxBytes, tc, numOutputRows, peakMemory, spillSize, numTasksFallBacked,
          numPassthroughRows)
      }
    }
  }
}

private[window] object HashWindowGroupLimitEvaluatorFactory {
  // Default adaptive partial compaction thresholds (aligned with TopOne / adaptive partial agg).
  private[window] val MIN_COMPACTION: Double = 1.02
  private[window] val MIN_COMPACTION_TO_SPILL: Double = 1.1
}

/**
 * Paged Tungsten [[MemoryConsumer]] arena storing surviving winner [[UnsafeRow]]s for
 * [[HashTop1Map]]. Supports ON_HEAP and OFF_HEAP modes with zero per-row heap allocation.
 *
 * Page layout:
 *  - Leading 8 bytes of each page are unused so `encodePageNumberAndOffset` is never `0L`.
 *  - Each record is 8-byte aligned: `[4B allocSize][4B rowSize][rowBytes (padded to 8B)]`.
 *  - `updateRow` overwrites in place whenever `newRowSize <= allocSize`; otherwise appends a new
 *    record and tracks the replaced record in `deadBytes`.
 *  - `compact` migrates live rows into fresh pages and frees old pages to avoid spilling on
 *    monotonic worst-case inputs.
 *  - Holds a proportional reserve (`reservePages`) released right before sort fallback so the
 *    external sorter always has memory even when the table exhausted task execution memory.
 */
private[window] final class RowArena(
    tmm: TaskMemoryManager,
    maxBytes: Long,
    mapBytesUsed: () => Long)
  extends MemoryConsumer(tmm, tmm.getTungstenMemoryMode) {

  import RowArena._

  private val dataPages = new ArrayBuffer[MemoryBlock]()
  private val reservePages = new ArrayBuffer[MemoryBlock]()
  private val maxDataPageSize: Long =
    math.min(maxBytes, math.min(MAX_DATA_PAGE_SIZE, tmm.pageSizeBytes()))
  private val initialPageSize: Long = if (maxBytes == Long.MaxValue) {
    math.min(INITIAL_DATA_PAGE_SIZE, maxDataPageSize)
  } else {
    math.min(INITIAL_DATA_PAGE_SIZE, math.max(16L * 1024L, maxBytes / 8L))
  }
  private val proactiveCompactMinDeadBytes: Long =
    math.min(PROACTIVE_COMPACT_MIN_DEAD_BYTES, math.max(32L * 1024L, maxBytes / 8L))

  private var nextDataPageSize: Long = initialPageSize
  private var currentPage: MemoryBlock = _
  private var pageCursor: Long = 0L
  private var pageEnd: Long = 0L
  private var reservedBytes: Long = 0L
  private var reserveActive: Boolean = maxBytes == Long.MaxValue

  private var liveBytes: Long = 0L
  private var deadBytes: Long = 0L
  private var peakBytes: Long = 0L

  override def spill(size: Long, trigger: MemoryConsumer): Long = 0L

  def getPeakBytes: Long = peakBytes

  def shouldCompact: Boolean = deadBytes > 0L && deadBytes >= liveBytes

  def shouldProactivelyCompact: Boolean =
    deadBytes >= proactiveCompactMinDeadBytes && deadBytes >= liveBytes

  /**
   * Releases held sorter reserve pages back to [[TaskMemoryManager]] before spilling to sorter,
   * returning the number of bytes released.
   */
  def releaseReserve(): Long = {
    val freed = reservedBytes
    reservePages.foreach(freePage)
    reservePages.clear()
    reservedBytes = 0L
    reserveActive = false
    freed
  }

  def appendRow(row: UnsafeRow): Long = {
    val rowSize = row.getSizeInBytes
    val allocSize = ByteArrayMethods.roundNumberOfBytesToNearestWord(rowSize)
    val recordBytes = 8L + allocSize
    if (currentPage == null || pageCursor + recordBytes > pageEnd) {
      val minReq = 8L + recordBytes
      val page = allocBlock(
        math.max(minReq, nextDataPageSize), minReq, dataPages.length + reservePages.length,
        getUsed + mapBytesUsed())
      if (page == null) {
        return 0L
      }
      dataPages += page
      currentPage = page
      pageCursor = page.getBaseOffset + 8L
      pageEnd = page.getBaseOffset + page.size()
      nextDataPageSize = math.min(maxDataPageSize, nextDataPageSize * 2L)
      maybeGrowReserve()
    }
    val addr = writeRecord(
      currentPage, pageCursor, row.getBaseObject, row.getBaseOffset, rowSize, allocSize)
    pageCursor += recordBytes
    liveBytes += recordBytes
    addr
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
        val oldRecBytes = 8L + oldAllocSize
        liveBytes -= oldRecBytes
        deadBytes += oldRecBytes
      }
      newAddr
    }
  }

  def markDead(addr: Long): Unit = {
    val recBytes = 8L + Platform.getInt(tmm.getPage(addr), tmm.getOffsetInPage(addr))
    liveBytes -= recBytes
    deadBytes += recBytes
  }

  def pointToRow(addr: Long, target: UnsafeRow): Unit = {
    val base = tmm.getPage(addr)
    val off = tmm.getOffsetInPage(addr)
    target.pointTo(base, off + 8L, Platform.getInt(base, off + 4L))
  }

  /**
   * Migrates live rows referenced by `map` into fresh pages, updates each entry's value address
   * in place, and frees old pages. Retains both old and new pages on mid-compaction OOM so every
   * entry in `map` stays valid.
   */
  def compact(map: BytesToBytesMap): Boolean = {
    if (deadBytes == 0L || dataPages.isEmpty) {
      return false
    }
    val oldPages = dataPages.toArray
    val newPages = new ArrayBuffer[MemoryBlock]()
    var curPage: MemoryBlock = null
    var curCursor = 0L
    var curEnd = 0L
    var nextSize = math.max(initialPageSize, math.min(maxDataPageSize, liveBytes + 64L))
    var newAllocBytes = 0L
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
        val minReq = 8L + recordBytes
        val page = allocBlock(
          math.max(minReq, nextSize), minReq,
          oldPages.length + newPages.length + reservePages.length,
          mapBytesUsed() + newAllocBytes)
        if (page == null) {
          dataPages ++= newPages
          if (curPage != null) {
            currentPage = curPage
            pageCursor = curCursor
            pageEnd = curEnd
          }
          liveBytes = liveBytes - migratedOldBytes + newLiveBytes
          deadBytes += migratedOldBytes
          return false
        }
        newPages += page
        newAllocBytes += page.size()
        curPage = page
        curCursor = page.getBaseOffset + 8L
        curEnd = page.getBaseOffset + page.size()
        nextSize = math.min(maxDataPageSize, nextSize * 2L)
      }

      val newAddr = writeRecord(curPage, curCursor, oldBase, oldOff + 8L, rowSize, allocSize)
      curCursor += recordBytes
      Platform.putLong(valBase, valOff, newAddr)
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
    releaseReserve()
    dataPages.foreach(freePage)
    dataPages.clear()
    currentPage = null
    pageCursor = 0L
    pageEnd = 0L
    liveBytes = 0L
    deadBytes = 0L
  }

  private def writeRecord(
      dstPage: MemoryBlock,
      dstOff: Long,
      srcBase: Object,
      srcOff: Long,
      rowSize: Int,
      allocSize: Int): Long = {
    val dstBase = dstPage.getBaseObject
    Platform.putInt(dstBase, dstOff, allocSize)
    Platform.putInt(dstBase, dstOff + 4L, rowSize)
    Platform.copyMemory(srcBase, srcOff, dstBase, dstOff + 8L, rowSize)
    tmm.encodePageNumberAndOffset(dstPage, dstOff)
  }

  private def maybeGrowReserve(): Unit = {
    if (!reserveActive) {
      return
    }
    val tableBytes = (getUsed - reservedBytes) + mapBytesUsed()
    val target = math.max(INITIAL_RESERVE_BYTES, tableBytes / RESERVE_FRACTION)
    val needed = target - reservedBytes
    if (needed >= RESERVE_STEP_BYTES || (reservedBytes == 0L && needed > 0L)) {
      val desired = math.min(needed, maxDataPageSize)
      val minReq = math.min(desired, INITIAL_RESERVE_BYTES)
      val page = allocBlock(
        desired, minReq, dataPages.length + reservePages.length, getUsed + mapBytesUsed())
      if (page != null) {
        reservePages += page
        reservedBytes += page.size()
      }
    }
  }

  private def allocBlock(
      desiredSize: Long,
      minRequired: Long,
      pageCount: Int,
      usedForCap: Long): MemoryBlock = {
    if (pageCount >= MAX_DATA_PAGES || minRequired > TaskMemoryManager.MAXIMUM_PAGE_SIZE_BYTES) {
      return null
    }
    val remaining = if (maxBytes == Long.MaxValue) Long.MaxValue else maxBytes - usedForCap
    if (remaining < minRequired) {
      return null
    }
    val capped = math.min(
      desiredSize, math.min(remaining, TaskMemoryManager.MAXIMUM_PAGE_SIZE_BYTES))
    try {
      val page = allocatePage(capped, minRequired)
      peakBytes = math.max(peakBytes, getUsed)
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
  private val INITIAL_RESERVE_BYTES: Long = 256L * 1024L
  private val RESERVE_STEP_BYTES: Long = 1024L * 1024L
  private val RESERVE_FRACTION: Long = 8L
}

/**
 * Fixed-width top-1 map built directly on an unmodified [[BytesToBytesMap]] and [[RowArena]].
 * Each map entry stores a 16-byte value `[valAddr: Long, orderPrefix: Long]` where `orderPrefix`
 * is Spark's monotonic [[SortPrefix]] for `orderSpec.head`.
 */
private[window] final class HashTop1Map(
    tmm: TaskMemoryManager,
    output: Seq[Attribute],
    orderSpec: Seq[SortOrder],
    keyProjection: UnsafeProjection,
    keyOperations: UnsafeRowKeyOperations,
    ordering: Ordering[InternalRow],
    maxBytes: Long) {

  private val firstOrder = BindReferences.bindReference(orderSpec.head, output)
  private val prefixComparator = SortPrefixUtils.getPrefixComparator(firstOrder)
  private val hasPrefix = prefixComparator.compare(0L, 1L) != 0
  private val prefixExpr = SortPrefix(firstOrder)
  private val prefixNullVal = prefixExpr.nullValue
  private lazy val prefixProj = UnsafeProjection.create(Seq(prefixExpr))

  private val initialCapacity: Int = {
    val cap = if (maxBytes == Long.MaxValue) 4096 else math.min(4096, (maxBytes / 256L).toInt)
    math.max(64, Integer.highestOneBit(math.max(64, cap)))
  }
  private val mapPageSize: Long = if (maxBytes == Long.MaxValue) {
    math.min(tmm.pageSizeBytes(), 1024L * 1024L)
  } else {
    math.min(tmm.pageSizeBytes(), math.max(16L * 1024L, maxBytes / 8L))
  }

  private val map = new BytesToBytesMap(tmm, initialCapacity, mapPageSize, keyOperations)
  private val arena = new RowArena(tmm, maxBytes, () => map.getTotalMemoryConsumption)
  private val valueBuf = new Array[Long](2)
  private val bestRow = new UnsafeRow(output.length)
  private var peakBytes: Long = totalMemoryUsed

  def numKeys: Int = map.numKeys()

  def totalMemoryUsed: Long = map.getTotalMemoryConsumption + arena.getUsed

  def peakMemoryUsed: Long = {
    peakBytes = math.max(peakBytes, totalMemoryUsed)
    math.max(peakBytes, map.getPeakMemoryUsedBytes + arena.getPeakBytes)
  }

  def releaseSorterReserve(): Long = arena.releaseReserve()

  private def computePrefix(row: UnsafeRow): Long = {
    if (!hasPrefix) {
      0L
    } else {
      val p = prefixProj.apply(row)
      if (p.isNullAt(0)) prefixNullVal else p.getLong(0)
    }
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
    val newPrefix = computePrefix(row)

    if (!loc.isDefined) {
      if (maxBytes != Long.MaxValue && totalMemoryUsed > maxBytes) {
        if (!arena.shouldCompact || !arena.compact(map) || totalMemoryUsed > maxBytes) {
          return false
        }
      }
      var valAddr = arena.appendRow(row)
      if (valAddr == 0L && arena.shouldCompact && arena.compact(map)) {
        valAddr = arena.appendRow(row)
      }
      if (valAddr == 0L) {
        return false
      }
      valueBuf(0) = valAddr
      valueBuf(1) = newPrefix
      if (!loc.append(
          key.getBaseObject, key.getBaseOffset, key.getSizeInBytes,
          valueBuf, Platform.LONG_ARRAY_OFFSET, 16)) {
        arena.markDead(valAddr)
        return false
      }
    } else {
      val valBase = loc.getValueBase
      val valOff = loc.getValueOffset
      val prefixCmp = if (hasPrefix) {
        prefixComparator.compare(newPrefix, Platform.getLong(valBase, valOff + 8L))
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
      if (newAddr == 0L && arena.shouldCompact && arena.compact(map)) {
        newAddr = arena.updateRow(Platform.getLong(valBase, valOff), row)
      }
      if (newAddr == 0L) {
        return false
      }
      Platform.putLong(valBase, valOff, newAddr)
      Platform.putLong(valBase, valOff + 8L, newPrefix)
      if (arena.shouldProactivelyCompact) {
        arena.compact(map)
      }
    }
    peakBytes = math.max(peakBytes, totalMemoryUsed)
    true
  }

  /** Destructively iterates over surviving winner rows; caller must call [[freeAll]] afterwards. */
  def destructiveRowIterator(): Iterator[UnsafeRow] = {
    peakBytes = math.max(peakBytes, totalMemoryUsed)
    val iter = map.destructiveIterator()
    val emitRow = new UnsafeRow(output.length)
    new Iterator[UnsafeRow] {
      override def hasNext: Boolean = iter.hasNext
      override def next(): UnsafeRow = {
        val loc = iter.next()
        arena.pointToRow(Platform.getLong(loc.getValueBase, loc.getValueOffset), emitRow)
        emitRow
      }
    }
  }

  def freeAll(): Unit = {
    peakBytes = math.max(peakBytes, totalMemoryUsed)
    map.free()
    arena.freeAll()
  }
}

/**
 * Emits the first row of each semantic partition group from a stream already sorted by
 * `partitionSpec ++ orderSpec`, supporting [[UnsafeRowKeyOperations]] without per-row copies.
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

  override def hasNext: Boolean = {
    while (!rowReady && sortedInput.hasNext) {
      val row = sortedInput.next().asInstanceOf[UnsafeRow]
      val group = grouping.apply(row)
      val same = currentGroup != null &&
        (if (keyOperations == null) {
          group == currentGroup
        } else {
          keyOperations.areEqual(group, currentGroup)
        })
      if (!same) {
        currentGroup = group.copy()
        nextRow = row
        rowReady = true
      }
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
    testMaxBytes: Long,
    taskContext: TaskContext,
    numOutputRows: SQLMetric,
    peakMemory: SQLMetric,
    spillSize: SQLMetric,
    numTasksFallBacked: SQLMetric,
    numPassthroughRows: SQLMetric)
  extends Iterator[InternalRow] {

  import HashWindowGroupLimitEvaluatorFactory._

  private val tmm = taskContext.taskMemoryManager()
  private val keySchema = StructType(partitionSpec.zipWithIndex.map { case (e, i) =>
    StructField(s"k$i", e.dataType, e.nullable)
  })
  private val keyProjection = UnsafeProjection.create(partitionSpec, output)
  private val keyOperations: UnsafeRowKeyOperations =
    if (UnsafeRowUtils.isBinaryStable(keySchema)) null else new UnsafeRowKeyOperations(keySchema)
  private val ordering = GenerateOrdering.generate(orderSpec, output)

  private var inputUnsafeProj: UnsafeProjection = _
  private var currentMap: HashTop1Map = _
  private var sorter: UnsafeExternalRowSorter = _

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

  private def createMap(): HashTop1Map = new HashTop1Map(
    tmm, output, orderSpec, keyProjection, keyOperations, ordering, testMaxBytes)

  private def ensureSorter(releasedReserveBytes: Long = 0L): UnsafeExternalRowSorter = {
    if (sorter == null) {
      val sortOrder = partitionSpec.map(SortOrder(_, Ascending)) ++ orderSpec
      val sortOrdering = RowOrdering.create(sortOrder, output)
      val boundFirst = BindReferences.bindReference(sortOrder.head, output)
      val prefixCmp = SortPrefixUtils.getPrefixComparator(boundFirst)
      val prefixExpr = SortPrefix(boundFirst)
      val prefixProj = UnsafeProjection.create(Seq(prefixExpr))
      val prefixComputer = new UnsafeExternalRowSorter.PrefixComputer {
        private val result = new UnsafeExternalRowSorter.PrefixComputer.Prefix
        override def computePrefix(row: InternalRow):
            UnsafeExternalRowSorter.PrefixComputer.Prefix = {
          val prefix = prefixProj.apply(row)
          result.isNull = prefix.isNullAt(0)
          result.value = if (result.isNull) prefixExpr.nullValue else prefix.getLong(0)
          result
        }
      }
      // Keep the sorter's data page at most half of the released reserve so its initial pointer
      // array always fits alongside a data page even when execution memory was fully exhausted.
      val pageSize = if (releasedReserveBytes > 0L) {
        math.min(tmm.pageSizeBytes(), math.max(64L * 1024L, releasedReserveBytes / 2L))
      } else {
        tmm.pageSizeBytes()
      }
      sorter = UnsafeExternalRowSorter.create(
        DataTypeUtils.fromAttributes(output), sortOrdering, prefixCmp, prefixComputer, pageSize,
        false)
    }
    sorter
  }

  private def freeCurrentMap(): Unit = {
    if (currentMap != null) {
      peakMemoryBytes = math.max(peakMemoryBytes, currentMap.peakMemoryUsed)
      currentMap.freeAll()
      currentMap = null
    }
  }

  private def drainMapToSorter(): Unit = {
    if (currentMap != null) {
      peakMemoryBytes = math.max(peakMemoryBytes, currentMap.peakMemoryUsed)
      // Release sorter reserve AND map's pointer array before initializing/inserting into sorter.
      val released = currentMap.releaseSorterReserve()
      if (currentMap.numKeys > 0) {
        val iter = currentMap.destructiveRowIterator()
        val s = ensureSorter(released)
        while (iter.hasNext) {
          s.insertRow(iter.next())
        }
      }
      freeCurrentMap()
    }
  }

  private def shouldBypassAtSpill(
      processedRows: Long,
      nextCheckRow: Long,
      windowKeys: Long,
      keys: Int): Boolean = {
    if (processedRows < math.max(minRows, 1L)) {
      false
    } else {
      val recentRows = processedRows - math.max(0L, nextCheckRow - 2L * minRows)
      val recentKeys = keys.toLong - windowKeys
      recentRows < recentKeys.toDouble * MIN_COMPACTION_TO_SPILL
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

    def fallbackDirectToSorter(row: UnsafeRow): Unit = {
      freeCurrentMap()
      spilled = true
      ensureSorter().insertRow(row)
      directToSorter = true
    }

    try {
      currentMap = createMap()
    } catch {
      case _: SparkOutOfMemoryError => directToSorter = true
    }

    while (!bypassed && input.hasNext) {
      val row = toUnsafeRow(input.next())
      if (directToSorter) {
        spilled = true
        ensureSorter().insertRow(row)
      } else if (currentMap.insertOrUpdate(row)) {
        processedRows += 1L
        if (adaptive && minRows > 0L && processedRows == nextCheckRow) {
          if (processedRows < currentMap.numKeys.toDouble * MIN_COMPACTION) {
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
        spilled = true
        val hadEntries = currentMap.numKeys > 0
        drainMapToSorter()
        if (!hadEntries) {
          fallbackDirectToSorter(row)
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
              fallbackDirectToSorter(row)
            }
          } catch {
            case _: SparkOutOfMemoryError => fallbackDirectToSorter(row)
          }
        }
      }
    }

    if (bypassed) {
      val parts = new ArrayBuffer[Iterator[InternalRow]]()
      if (sorter != null) {
        parts += new Top1SortedMergeIterator(sorter.sort(), output, partitionSpec, keyOperations)
      }
      if (currentMap != null && currentMap.numKeys > 0) {
        parts += drainMapIterator(currentMap)
      } else {
        freeCurrentMap()
      }
      val tail = if (pendingPassThroughRow != null) {
        Iterator.single(pendingPassThroughRow) ++ input.map(toUnsafeRow)
      } else {
        input.map(toUnsafeRow)
      }
      parts += tail.map { r =>
        if (numPassthroughRows != null) {
          numPassthroughRows += 1L
        }
        r
      }
      outputIter = parts.iterator.flatten
    } else if (sorter != null) {
      drainMapToSorter()
      outputIter = new Top1SortedMergeIterator(sorter.sort(), output, partitionSpec, keyOperations)
    } else if (currentMap != null && currentMap.numKeys > 0) {
      outputIter = drainMapIterator(currentMap)
    } else {
      close()
    }
  }

  private def drainMapIterator(mapToDrain: HashTop1Map): Iterator[InternalRow] = {
    val iter = mapToDrain.destructiveRowIterator()
    new Iterator[InternalRow] {
      override def hasNext: Boolean = {
        val more = iter.hasNext
        if (!more) {
          freeCurrentMap()
        }
        more
      }
      override def next(): InternalRow = iter.next()
    }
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

  private def close(): Unit = {
    if (!closed) {
      closed = true
      if (!metricsReported) {
        metricsReported = true
        if (currentMap != null) {
          peakMemoryBytes = math.max(peakMemoryBytes, currentMap.peakMemoryUsed)
        }
        if (sorter != null) {
          peakMemoryBytes = math.max(peakMemoryBytes, sorter.getPeakMemoryUsage)
          spillSize.add(sorter.getSpillSize)
        }
        if (peakMemoryBytes > 0L) {
          peakMemory.add(peakMemoryBytes)
          taskContext.taskMetrics().incPeakExecutionMemory(peakMemoryBytes)
        }
        if (spilled) {
          numTasksFallBacked += 1L
        }
      }
      freeCurrentMap()
      if (sorter != null) {
        sorter.cleanupResources()
        sorter = null
      }
    }
  }
}
