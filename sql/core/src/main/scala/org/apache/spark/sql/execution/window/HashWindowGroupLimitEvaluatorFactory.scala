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

import java.io.{BufferedInputStream, BufferedOutputStream, DataInputStream, DataOutputStream, File, FileInputStream, FileOutputStream}

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.{PartitionEvaluator, PartitionEvaluatorFactory, SparkEnv, TaskContext}
import org.apache.spark.memory.{MemoryConsumer, SparkOutOfMemoryError, TaskMemoryManager}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Ascending, Attribute, AttributeReference, BindReferences, BoundReference, Expression, JoinedRow, RowOrdering, SortOrder, SortPrefix, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateOrdering
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.{UnsafeRowKeyOperations, UnsafeRowUtils}
import org.apache.spark.sql.execution.{SortPrefixUtils, UnsafeExternalRowSorter}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.{BooleanType, ByteType, DateType, DayTimeIntervalType, DoubleType, FloatType, IntegerType, LongType, ShortType, StructField, StructType, TimestampNTZType, TimestampType, TimeType, YearMonthIntervalType}
import org.apache.spark.storage.{BlockId, BlockManager}
import org.apache.spark.unsafe.Platform
import org.apache.spark.unsafe.array.ByteArrayMethods
import org.apache.spark.unsafe.hash.Murmur3_x86_32
import org.apache.spark.unsafe.map.BytesToBytesMap
import org.apache.spark.unsafe.memory.MemoryBlock
import org.apache.spark.util.collection.unsafe.sort.PrefixComparator
import org.apache.spark.util.collection.unsafe.sort.PrefixComparators.DoublePrefixComparator

/**
 * Separates `child.output` into columns readable directly from the grouping key (`partitionSpec`,
 * when equal values are guaranteed binary-identical) and the remaining `payloadAttrs`, so partition
 * keys are never stored twice in the hash map or arena.
 */
private[window] final class KeyPayloadLayout(
    val partitionSpec: Seq[Expression],
    val orderSpec: Seq[SortOrder],
    val output: Seq[Attribute]) extends Serializable {

  val keySchema: StructType = StructType(partitionSpec.zipWithIndex.map { case (e, i) =>
    StructField(s"k$i", e.dataType, e.nullable)
  })
  val binaryStableKey: Boolean = UnsafeRowUtils.isBinaryStable(keySchema)

  // Output attributes that match a partitionSpec expression and can be read back from keyRow.
  private val keyOrdinalByExprId: Map[org.apache.spark.sql.catalyst.expressions.ExprId, Int] = {
    output.flatMap { a =>
      if (UnsafeRowUtils.equalValuesStoredAlike(a.dataType)) {
        val idx = partitionSpec.indexWhere(_.semanticEquals(a))
        if (idx >= 0) Some(a.exprId -> idx) else None
      } else {
        None
      }
    }.toMap
  }

  val payloadAttrs: Seq[Attribute] = output.filterNot(a => keyOrdinalByExprId.contains(a.exprId))
  val payloadSchema: StructType = DataTypeUtils.fromAttributes(payloadAttrs)
  val isFixedPayload: Boolean = payloadAttrs.forall(a => UnsafeRow.isFixedLength(a.dataType))

  private val payloadOrdinalByExprId: Map[org.apache.spark.sql.catalyst.expressions.ExprId, Int] =
    payloadAttrs.zipWithIndex.map { case (a, i) => a.exprId -> i }.toMap

  // Expressions bound to JoinedRow(keyRow, payloadRow) that reconstruct `output` in order.
  val reconstructExprs: Seq[BoundReference] = output.map { a =>
    keyOrdinalByExprId.get(a.exprId) match {
      case Some(kIdx) =>
        val keyExpr = partitionSpec(kIdx)
        BoundReference(kIdx, a.dataType, a.nullable || keyExpr.nullable)
      case None =>
        BoundReference(partitionSpec.length + payloadOrdinalByExprId(a.exprId),
          a.dataType, a.nullable)
    }
  }

  val orderReferencesKey: Boolean = {
    val payloadIds = payloadOrdinalByExprId.keySet
    orderSpec.exists(_.references.exists(a => !payloadIds.contains(a.exprId)))
  }

  private val keySyntheticAttrs: Seq[AttributeReference] = partitionSpec.zipWithIndex.map {
    case (e, i) => AttributeReference(s"_k$i", e.dataType, e.nullable)()
  }

  // `orderSpec` rewritten to reference `keySyntheticAttrs ++ payloadAttrs` when it uses key cols,
  // or directly `payloadAttrs` otherwise.
  val orderCompareAttrs: Seq[Attribute] =
    if (orderReferencesKey) keySyntheticAttrs ++ payloadAttrs else payloadAttrs

  val remappedOrderSpec: Seq[SortOrder] = if (!orderReferencesKey) {
    orderSpec
  } else {
    orderSpec.map { so =>
      so.transform {
        case a: Attribute if keyOrdinalByExprId.contains(a.exprId) =>
          keySyntheticAttrs(keyOrdinalByExprId(a.exprId))
      }.asInstanceOf[SortOrder]
    }
  }
}

/**
 * Partition evaluator factory for the non-codegen fallback path of hash-based [[PartialHash]] and
 * [[FinalHash]] [[WindowGroupLimitExec]] (`RowNumber`, `limit >= 1`).
 */
private[window] class HashWindowGroupLimitEvaluatorFactory(
    helper: HashTopNCodegenHelper,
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
        assert(tc != null, "TaskContext must be set when executing HashTopNLimitIterator")
        new HashTopNLimitIterator(
          inputs.head, helper, tc, numOutputRows, peakMemory, spillSize, numTasksFallBacked,
          numPassthroughRows)
      }
    }
  }
}

/**
 * Serializable factory held by WholeStageCodegen generated code without referencing the
 * [[org.apache.spark.sql.execution.SparkPlan]] tree.
 */
private[window] final class HashTopNCodegenHelper(
    val layout: KeyPayloadLayout,
    val limit: Int,
    val isPartial: Boolean,
    val adaptivePartialEnabled: Boolean,
    val minRows: Long,
    val testMaxBytes: Long) extends Serializable {

  def createDriver(
      peakMemory: SQLMetric,
      spillSize: SQLMetric,
      numTasksFallBacked: SQLMetric): HashTopNDriver = {
    val tc = TaskContext.get()
    assert(tc != null, "TaskContext must be set when executing HashTopNDriver")
    new HashTopNDriver(
      layout, limit, isPartial, adaptivePartialEnabled, minRows, testMaxBytes,
      tc, peakMemory, spillSize, numTasksFallBacked)
  }
}

private[window] final case class SpillPartition(
    blockId: BlockId,
    file: File,
    depth: Int,
    numRecords: Long)

/**
 * Grace-Hash (radix-partitioned) spill writer/reader backed by Spark's [[BlockManager]] and
 * [[org.apache.spark.serializer.SerializerManager]]. Routes spilled `(key, payload, prefix)`
 * records into `numPartitions` sequential temp files using level-salted hashing, eliminating
 * external sorting, double merge iterators, and large memory reserves on spill.
 */
private[window] final class GracePartitionSpill(
    numPartitions: Int,
    depth: Int,
    keyOperations: UnsafeRowKeyOperations) {

  import GracePartitionSpill._

  private val env = SparkEnv.get
  private val blockManager: BlockManager = env.blockManager
  private val serializerManager = env.serializerManager
  private val seed: Int = 42 + depth * 0x9e3779b9
  private val mask: Int = numPartitions - 1

  private val blockIds = new Array[BlockId](numPartitions)
  private val files = new Array[File](numPartitions)
  private val streams = new Array[DataOutputStream](numPartitions)
  private val counts = new Array[Long](numPartitions)
  private var copyBuf = new Array[Byte](4096)

  private def partitionFor(key: UnsafeRow): Int = {
    val h = if (keyOperations == null) {
      Murmur3_x86_32.hashUnsafeBytes2(
        key.getBaseObject, key.getBaseOffset, key.getSizeInBytes, seed)
    } else {
      mix(keyOperations.hash(key), seed)
    }
    h & mask
  }

  private def ensureStream(p: Int): DataOutputStream = {
    var out = streams(p)
    if (out == null) {
      val (bid, file) = blockManager.diskBlockManager.createTempLocalBlock()
      blockIds(p) = bid
      files(p) = file
      val bos = new BufferedOutputStream(new FileOutputStream(file), WRITE_BUFFER_BYTES)
      out = new DataOutputStream(serializerManager.wrapStream(bid, bos))
      streams(p) = out
    }
    out
  }

  private def writeUnsafeRow(out: DataOutputStream, row: UnsafeRow): Unit = {
    val len = row.getSizeInBytes
    if (len > 0) {
      if (copyBuf.length < len) {
        copyBuf = new Array[Byte](math.max(len, copyBuf.length * 2))
      }
      Platform.copyMemory(row.getBaseObject, row.getBaseOffset,
        copyBuf, Platform.BYTE_ARRAY_OFFSET, len)
      out.write(copyBuf, 0, len)
    }
  }

  def write(key: UnsafeRow, payload: UnsafeRow, prefix: Long): Unit = {
    val p = partitionFor(key)
    val out = ensureStream(p)
    out.writeInt(key.getSizeInBytes)
    out.writeInt(payload.getSizeInBytes)
    out.writeLong(prefix)
    writeUnsafeRow(out, key)
    writeUnsafeRow(out, payload)
    counts(p) += 1L
  }

  /** Closes open partition streams and returns non-empty partitions plus total bytes spilled. */
  def finish(): (Seq[SpillPartition], Long) = {
    val result = new ArrayBuffer[SpillPartition]()
    var bytesSpilled = 0L
    var p = 0
    while (p < numPartitions) {
      val out = streams(p)
      if (out != null) {
        out.writeInt(-1) // EOF sentinel
        out.close()
        streams(p) = null
        val len = files(p).length()
        bytesSpilled += len
        result += SpillPartition(blockIds(p), files(p), depth + 1, counts(p))
      }
      p += 1
    }
    (result.toSeq, bytesSpilled)
  }

  def abort(): Unit = {
    var p = 0
    while (p < numPartitions) {
      if (streams(p) != null) {
        try { streams(p).close() } catch { case _: Throwable => }
        streams(p) = null
      }
      if (files(p) != null) {
        files(p).delete()
        files(p) = null
      }
      p += 1
    }
  }
}

private[window] object GracePartitionSpill {
  private val WRITE_BUFFER_BYTES: Int = 8 * 1024
  private val READ_BUFFER_BYTES: Int = 32 * 1024

  private def mix(h0: Int, seed: Int): Int = {
    var h = h0 ^ seed
    h ^= (h >>> 16)
    h *= 0x85ebca6b
    h ^= (h >>> 13)
    h *= 0xc2b2ae35
    h ^ (h >>> 16)
  }

  def readPartition(
      part: SpillPartition,
      numKeyFields: Int,
      numPayloadFields: Int)(
      consume: (UnsafeRow, UnsafeRow, Long) => Unit): Unit = {
    val sm = SparkEnv.get.serializerManager
    val bis = new BufferedInputStream(new FileInputStream(part.file), READ_BUFFER_BYTES)
    val in = new DataInputStream(sm.wrapStream(part.blockId, bis))
    var keyBuf = new Array[Byte](256)
    var payloadBuf = new Array[Byte](512)
    val keyRow = new UnsafeRow(numKeyFields)
    val payloadRow = new UnsafeRow(numPayloadFields)
    try {
      var kLen = in.readInt()
      while (kLen >= 0) {
        val pLen = in.readInt()
        val prefix = in.readLong()
        if (keyBuf.length < kLen) {
          keyBuf = new Array[Byte](math.max(kLen, keyBuf.length * 2))
        }
        if (payloadBuf.length < pLen) {
          payloadBuf = new Array[Byte](math.max(pLen, payloadBuf.length * 2))
        }
        if (kLen > 0) in.readFully(keyBuf, 0, kLen)
        if (pLen > 0) in.readFully(payloadBuf, 0, pLen)
        keyRow.pointTo(keyBuf, Platform.BYTE_ARRAY_OFFSET, kLen)
        payloadRow.pointTo(payloadBuf, Platform.BYTE_ARRAY_OFFSET, pLen)
        consume(keyRow, payloadRow, prefix)
        kLen = in.readInt()
      }
    } finally {
      try { in.close() } catch { case _: Throwable => }
      part.file.delete()
    }
  }
}

/**
 * Paged Tungsten [[MemoryConsumer]] arena storing variable-length payload rows (and all payload
 * rows for `limit > 1`). Supports ON_HEAP and OFF_HEAP modes, in-place updates when
 * `newSize <= allocSize`, and crash-safe in-memory compaction to reclaim dead rows without spill.
 */
private[window] final class RowArena(
    tmm: TaskMemoryManager,
    maxBytes: Long,
    externalBytesUsed: () => Long)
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
  private val proactiveCompactMinDeadBytes: Long =
    math.min(PROACTIVE_COMPACT_MIN_DEAD_BYTES, math.max(32L * 1024L, maxBytes / 8L))

  private var nextDataPageSize: Long = initialPageSize
  private var currentPage: MemoryBlock = _
  private var pageCursor: Long = 0L
  private var pageEnd: Long = 0L
  private var liveBytes: Long = 0L
  private var deadBytes: Long = 0L
  private var peakBytes: Long = 0L

  override def spill(size: Long, trigger: MemoryConsumer): Long = 0L

  def getPeakBytes: Long = peakBytes

  def shouldCompact: Boolean = deadBytes > 0L && deadBytes >= liveBytes

  def shouldProactivelyCompact: Boolean =
    deadBytes >= proactiveCompactMinDeadBytes && deadBytes >= liveBytes

  def appendRow(row: UnsafeRow): Long = {
    val rowSize = row.getSizeInBytes
    val allocSize = ByteArrayMethods.roundNumberOfBytesToNearestWord(rowSize)
    val recordBytes = 8L + allocSize
    if (currentPage == null || pageCursor + recordBytes > pageEnd) {
      val minReq = 8L + recordBytes
      val page = allocBlock(
        math.max(minReq, nextDataPageSize), minReq, dataPages.length,
        getUsed + externalBytesUsed())
      if (page == null) {
        return 0L
      }
      dataPages += page
      currentPage = page
      pageCursor = page.getBaseOffset + 8L
      pageEnd = page.getBaseOffset + page.size()
      nextDataPageSize = math.min(maxDataPageSize, nextDataPageSize * 2L)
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
      if (rowSize > 0) {
        Platform.copyMemory(row.getBaseObject, row.getBaseOffset, oldBase, oldOff + 8L, rowSize)
      }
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
   * Migrates every live address visited by `visitLive` into fresh pages and frees old pages.
   * `visitLive` invokes its callback `(oldAddr, updateAddr)` for each live slot. Retains both old
   * and new pages on mid-compaction OOM so every slot remains valid.
   */
  def compact(visitLive: ((Long, Long => Unit) => Boolean) => Unit): Boolean = {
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
    var aborted = false

    visitLive { (oldAddr, updateAddr) =>
      val oldBase = tmm.getPage(oldAddr)
      val oldOff = tmm.getOffsetInPage(oldAddr)
      val oldAllocSize = Platform.getInt(oldBase, oldOff)
      val rowSize = Platform.getInt(oldBase, oldOff + 4L)
      val allocSize = ByteArrayMethods.roundNumberOfBytesToNearestWord(rowSize)
      val recordBytes = 8L + allocSize

      if (curPage == null || curCursor + recordBytes > curEnd) {
        val minReq = 8L + recordBytes
        val page = allocBlock(
          math.max(minReq, nextSize), minReq, oldPages.length + newPages.length,
          externalBytesUsed() + newAllocBytes)
        if (page == null) {
          aborted = true
          false
        } else {
          newPages += page
          newAllocBytes += page.size()
          curPage = page
          curCursor = page.getBaseOffset + 8L
          curEnd = page.getBaseOffset + page.size()
          nextSize = math.min(maxDataPageSize, nextSize * 2L)
          val newAddr = writeRecord(curPage, curCursor, oldBase, oldOff + 8L, rowSize, allocSize)
          curCursor += recordBytes
          updateAddr(newAddr)
          newLiveBytes += recordBytes
          migratedOldBytes += 8L + oldAllocSize
          true
        }
      } else {
        val newAddr = writeRecord(curPage, curCursor, oldBase, oldOff + 8L, rowSize, allocSize)
        curCursor += recordBytes
        updateAddr(newAddr)
        newLiveBytes += recordBytes
        migratedOldBytes += 8L + oldAllocSize
        true
      }
    }

    if (aborted) {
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
    if (rowSize > 0) {
      Platform.copyMemory(srcBase, srcOff, dstBase, dstOff + 8L, rowSize)
    }
    tmm.encodePageNumberAndOffset(dstPage, dstOff)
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
}

/**
 * Lazy-grown max-heap holding up to `limit` surviving payload addresses per group for `limit > 1`.
 * The root (`index = 0`) is always the worst (largest under `orderSpec`) element so incoming rows
 * worse than `prefixes(0)` are rejected in O(1) without touching [[RowArena]].
 */
private[window] final class TopKHeap(initialCap: Int) {
  var addrs: Array[Long] = new Array[Long](initialCap)
  var prefixes: Array[Long] = new Array[Long](initialCap)
  var size: Int = 0

  def ensureCapacity(needed: Int, maxCap: Int): Long = {
    if (addrs.length >= needed) {
      0L
    } else {
      val newCap = math.min(maxCap, math.max(needed, addrs.length * 2))
      val delta = (newCap - addrs.length).toLong * 16L
      addrs = java.util.Arrays.copyOf(addrs, newCap)
      prefixes = java.util.Arrays.copyOf(prefixes, newCap)
      delta
    }
  }

  def push(
      addr: Long,
      prefix: Long,
      cmpSlots: (Long, Long, Long, Long) => Int): Unit = {
    var i = size
    size += 1
    while (i > 0) {
      val parent = (i - 1) >>> 1
      if (cmpSlots(prefix, addr, prefixes(parent), addrs(parent)) > 0) {
        addrs(i) = addrs(parent)
        prefixes(i) = prefixes(parent)
        i = parent
      } else {
        addrs(i) = addr
        prefixes(i) = prefix
        return
      }
    }
    addrs(0) = addr
    prefixes(0) = prefix
  }

  def replaceRoot(
      addr: Long,
      prefix: Long,
      cmpSlots: (Long, Long, Long, Long) => Int): Unit = {
    var i = 0
    val half = size >>> 1
    while (i < half) {
      var child = (i << 1) + 1
      val right = child + 1
      if (right < size &&
          cmpSlots(prefixes(right), addrs(right), prefixes(child), addrs(child)) > 0) {
        child = right
      }
      if (cmpSlots(prefixes(child), addrs(child), prefix, addr) > 0) {
        addrs(i) = addrs(child)
        prefixes(i) = prefixes(child)
        i = child
      } else {
        addrs(i) = addr
        prefixes(i) = prefix
        return
      }
    }
    addrs(i) = addr
    prefixes(i) = prefix
  }
}

/**
 * Grouped Top-K map built on an unmodified [[BytesToBytesMap]] with Key/Payload separation:
 *  - `limit == 1` + fixed-length payload: stores `payloadRow` inline inside `BytesToBytesMap`
 *    (zero [[RowArena]], zero indirection, single cache line with key).
 *  - `limit == 1` + variable-length payload: stores `[payloadAddr: Long, orderPrefix: Long]` (16B)
 *    pointing into a compactable [[RowArena]].
 *  - `limit > 1`: stores `[heapId: Int, count: Int, worstPrefix: Long]` (16B) backed by lazy-grown
 *    [[TopKHeap]]s and a compactable [[RowArena]].
 */
private[window] final class HashTopNMap(
    tmm: TaskMemoryManager,
    layout: KeyPayloadLayout,
    val limit: Int,
    keyOperations: UnsafeRowKeyOperations,
    ordering: Ordering[InternalRow],
    maxBytes: Long) {

  import HashTopNMap._

  private val inlineFixedTop1: Boolean = limit == 1 && layout.isFixedPayload
  private val numKeyFields: Int = layout.partitionSpec.length
  private val numPayloadFields: Int = layout.payloadAttrs.length

  private val firstOrder = BindReferences.bindReference(
    layout.remappedOrderSpec.head, layout.orderCompareAttrs)
  private val prefixComparator: PrefixComparator = SortPrefixUtils.getPrefixComparator(firstOrder)
  private val hasPrefix: Boolean = prefixComparator.compare(0L, 1L) != 0
  private val prefixExpr: SortPrefix = SortPrefix(firstOrder)
  private val prefixNullVal: Long = prefixExpr.nullValue
  private lazy val bestPrefixProj: UnsafeProjection = UnsafeProjection.create(Seq(prefixExpr))

  private val inlinePrefixReader: UnsafeRow => Long =
    if (!inlineFixedTop1 || !hasPrefix || layout.orderReferencesKey) {
      null
    } else {
      firstOrder.child match {
        case BoundReference(ord, dt, nullable) =>
          dt match {
            case BooleanType => (r: UnsafeRow) =>
              if (nullable && r.isNullAt(ord)) prefixNullVal else if (r.getBoolean(ord)) 1L else 0L
            case ByteType => (r: UnsafeRow) =>
              if (nullable && r.isNullAt(ord)) prefixNullVal else r.getByte(ord).toLong
            case ShortType => (r: UnsafeRow) =>
              if (nullable && r.isNullAt(ord)) prefixNullVal else r.getShort(ord).toLong
            case IntegerType | DateType | _: YearMonthIntervalType => (r: UnsafeRow) =>
              if (nullable && r.isNullAt(ord)) prefixNullVal else r.getInt(ord).toLong
            case LongType | TimestampType | TimestampNTZType | _: TimeType |
                _: DayTimeIntervalType => (r: UnsafeRow) =>
              if (nullable && r.isNullAt(ord)) prefixNullVal else r.getLong(ord)
            case FloatType => (r: UnsafeRow) =>
              if (nullable && r.isNullAt(ord)) prefixNullVal
              else DoublePrefixComparator.computePrefix(r.getFloat(ord).toDouble)
            case DoubleType => (r: UnsafeRow) =>
              if (nullable && r.isNullAt(ord)) prefixNullVal
              else DoublePrefixComparator.computePrefix(r.getDouble(ord))
            case _ => null
          }
        case _ => null
      }
    }

  private val initialCapacity: Int = {
    val cap = if (maxBytes == Long.MaxValue) 16384 else math.min(4096, (maxBytes / 256L).toInt)
    math.max(64, Integer.highestOneBit(math.max(64, cap)))
  }

  private val map: BytesToBytesMap = if (maxBytes == Long.MaxValue && keyOperations == null) {
    new BytesToBytesMap(tmm, initialCapacity, tmm.pageSizeBytes(), 64L * 1024L)
  } else {
    val pageSize = if (maxBytes == Long.MaxValue) {
      math.min(tmm.pageSizeBytes(), 4L * 1024L * 1024L)
    } else {
      math.min(tmm.pageSizeBytes(), math.max(16L * 1024L, maxBytes / 8L))
    }
    new BytesToBytesMap(tmm, initialCapacity, pageSize, keyOperations)
  }

  private val heaps: ArrayBuffer[TopKHeap] =
    if (limit > 1) new ArrayBuffer[TopKHeap]() else null
  private var heapBytesUsed: Long = 0L

  private val arena: RowArena = if (inlineFixedTop1) {
    null
  } else {
    new RowArena(tmm, maxBytes, () => map.getTotalMemoryConsumption + heapBytesUsed)
  }

  private val valueBuf = if (inlineFixedTop1) null else new Array[Long](2)
  private val cmpRowA = new UnsafeRow(numPayloadFields)
  private val cmpRowB = new UnsafeRow(numPayloadFields)
  private val joinedA = if (layout.orderReferencesKey) new JoinedRow else null
  private val joinedB = if (layout.orderReferencesKey) new JoinedRow else null
  private var lastLoc: BytesToBytesMap#Location = _
  private var activeKey: UnsafeRow = _
  private var peakBytes: Long = totalMemoryUsed

  def numKeys: Int = map.numKeys()

  def totalMemoryUsed: Long =
    map.getTotalMemoryConsumption + heapBytesUsed + (if (arena == null) 0L else arena.getUsed)

  def peakMemoryUsed: Long = {
    peakBytes = math.max(peakBytes, totalMemoryUsed)
    math.max(
      peakBytes,
      map.getPeakMemoryUsedBytes + heapBytesUsed + (if (arena == null) 0L else arena.getPeakBytes))
  }

  private def comparePayloads(key: UnsafeRow, a: UnsafeRow, b: UnsafeRow): Int = {
    if (layout.orderReferencesKey) {
      ordering.compare(joinedA(key, a), joinedB(key, b))
    } else {
      ordering.compare(a, b)
    }
  }

  private val cmpHeapSlots: (Long, Long, Long, Long) => Int =
    (pA: Long, addrA: Long, pB: Long, addrB: Long) => {
      val c = if (hasPrefix) prefixComparator.compare(pA, pB) else 0
      if (c != 0) {
        c
      } else {
        arena.pointToRow(addrA, cmpRowA)
        arena.pointToRow(addrB, cmpRowB)
        comparePayloads(activeKey, cmpRowA, cmpRowB)
      }
    }

  private def readInlineBestPrefix(key: UnsafeRow, valBase: Object, valOff: Long, valLen: Int):
      Long = {
    cmpRowB.pointTo(valBase, valOff, valLen)
    if (inlinePrefixReader != null) {
      inlinePrefixReader(cmpRowB)
    } else {
      val rowForProj: InternalRow =
        if (layout.orderReferencesKey) joinedB(key, cmpRowB) else cmpRowB
      val p = bestPrefixProj.apply(rowForProj)
      if (p.isNullAt(0)) prefixNullVal else p.getLong(0)
    }
  }

  private def compactArena(): Boolean = {
    arena.compact { visit =>
      if (limit == 1) {
        val iter = map.iterator()
        var cont = true
        while (cont && iter.hasNext) {
          val loc = iter.next()
          val vb = loc.getValueBase
          val vo = loc.getValueOffset
          cont = visit(Platform.getLong(vb, vo), newAddr => Platform.putLong(vb, vo, newAddr))
        }
      } else {
        var hIdx = 0
        var cont = true
        while (cont && hIdx < heaps.length) {
          val h = heaps(hIdx)
          var j = 0
          while (cont && j < h.size) {
            val slot = j
            cont = visit(h.addrs(slot), newAddr => h.addrs(slot) = newAddr)
            j += 1
          }
          hIdx += 1
        }
      }
    }
  }

  private def appendToArena(payload: UnsafeRow): Long = {
    var addr = arena.appendRow(payload)
    if (addr == 0L && arena.shouldCompact && compactArena()) {
      addr = arena.appendRow(payload)
    }
    addr
  }

  /**
   * Probes using only `key` and `newPrefix` before payload columns are evaluated/materialized.
   */
  def probeKey(key: UnsafeRow, hash: Int, newPrefix: Long): Int = {
    val loc = if (keyOperations == null) {
      map.lookup(key.getBaseObject, key.getBaseOffset, key.getSizeInBytes, hash)
    } else {
      map.lookup(key.getBaseObject, key.getBaseOffset, key.getSizeInBytes)
    }
    lastLoc = loc
    if (!loc.isDefined) {
      PROBE_ACCEPT
    } else if (limit > 1 && Platform.getInt(loc.getValueBase, loc.getValueOffset + 4L) < limit) {
      PROBE_ACCEPT
    } else if (!hasPrefix) {
      PROBE_NEED_FULL_CMP
    } else {
      val bestPrefix = if (inlineFixedTop1) {
        readInlineBestPrefix(key, loc.getValueBase, loc.getValueOffset, loc.getValueLength)
      } else {
        Platform.getLong(loc.getValueBase, loc.getValueOffset + 8L)
      }
      val cmp = prefixComparator.compare(newPrefix, bestPrefix)
      if (cmp > 0) PROBE_REJECT
      else if (cmp < 0) PROBE_ACCEPT
      else PROBE_NEED_FULL_CMP
    }
  }

  /**
   * Completes an insert/update for the key just probed by [[probeKey]]. Returns `false` if memory
   * is exhausted (after attempting arena compaction).
   */
  def applyProbed(
      key: UnsafeRow,
      payload: UnsafeRow,
      newPrefix: Long,
      needFullCmp: Boolean): Boolean = {
    val loc = lastLoc
    if (inlineFixedTop1) {
      if (!loc.isDefined) {
        if (maxBytes != Long.MaxValue && totalMemoryUsed > maxBytes) {
          return false
        }
        if (!loc.append(
            key.getBaseObject, key.getBaseOffset, key.getSizeInBytes,
            payload.getBaseObject, payload.getBaseOffset, payload.getSizeInBytes)) {
          return false
        }
      } else {
        val vb = loc.getValueBase
        val vo = loc.getValueOffset
        val vl = loc.getValueLength
        if (needFullCmp) {
          cmpRowB.pointTo(vb, vo, vl)
          if (comparePayloads(key, payload, cmpRowB) >= 0) {
            return true
          }
        }
        if (vl > 0) {
          Platform.copyMemory(payload.getBaseObject, payload.getBaseOffset, vb, vo, vl)
        }
      }
    } else if (limit == 1) {
      if (!applyVarLenTop1(loc, key, payload, newPrefix, needFullCmp)) {
        return false
      }
    } else {
      if (!applyTopK(loc, key, payload, newPrefix, needFullCmp)) {
        return false
      }
    }
    peakBytes = math.max(peakBytes, totalMemoryUsed)
    true
  }

  private def applyVarLenTop1(
      loc: BytesToBytesMap#Location,
      key: UnsafeRow,
      payload: UnsafeRow,
      newPrefix: Long,
      needFullCmp: Boolean): Boolean = {
    if (!loc.isDefined) {
      if (maxBytes != Long.MaxValue && totalMemoryUsed > maxBytes) {
        if (!arena.shouldCompact || !compactArena() || totalMemoryUsed > maxBytes) {
          return false
        }
      }
      val addr = appendToArena(payload)
      if (addr == 0L) {
        return false
      }
      valueBuf(0) = addr
      valueBuf(1) = newPrefix
      if (!loc.append(
          key.getBaseObject, key.getBaseOffset, key.getSizeInBytes,
          valueBuf, Platform.LONG_ARRAY_OFFSET, 16)) {
        arena.markDead(addr)
        return false
      }
    } else {
      val vb = loc.getValueBase
      val vo = loc.getValueOffset
      val oldAddr = Platform.getLong(vb, vo)
      if (needFullCmp) {
        arena.pointToRow(oldAddr, cmpRowB)
        if (comparePayloads(key, payload, cmpRowB) >= 0) {
          return true
        }
      }
      var newAddr = arena.updateRow(oldAddr, payload)
      if (newAddr == 0L && arena.shouldCompact && compactArena()) {
        newAddr = arena.updateRow(Platform.getLong(vb, vo), payload)
      }
      if (newAddr == 0L) {
        return false
      }
      Platform.putLong(vb, vo, newAddr)
      Platform.putLong(vb, vo + 8L, newPrefix)
      if (arena.shouldProactivelyCompact) {
        compactArena()
      }
    }
    true
  }

  private def applyTopK(
      loc: BytesToBytesMap#Location,
      key: UnsafeRow,
      payload: UnsafeRow,
      newPrefix: Long,
      needFullCmp: Boolean): Boolean = {
    activeKey = key
    if (!loc.isDefined) {
      if (maxBytes != Long.MaxValue && totalMemoryUsed > maxBytes) {
        if (!arena.shouldCompact || !compactArena() || totalMemoryUsed > maxBytes) {
          return false
        }
      }
      val addr = appendToArena(payload)
      if (addr == 0L) {
        return false
      }
      val heapId = heaps.length
      val initCap = math.min(limit, 4)
      val heap = new TopKHeap(initCap)
      heap.push(addr, newPrefix, cmpHeapSlots)
      // Pack (heapId: Int, count = 1: Int) into first 8 bytes, worstPrefix into second 8 bytes.
      valueBuf(0) = (heapId.toLong & 0xffffffffL) | (1L << 32)
      valueBuf(1) = newPrefix
      if (!loc.append(
          key.getBaseObject, key.getBaseOffset, key.getSizeInBytes,
          valueBuf, Platform.LONG_ARRAY_OFFSET, 16)) {
        arena.markDead(addr)
        return false
      }
      heaps += heap
      heapBytesUsed += initCap.toLong * 16L + 48L
    } else {
      val vb = loc.getValueBase
      val vo = loc.getValueOffset
      val heapId = Platform.getInt(vb, vo)
      val heap = heaps(heapId)
      if (heap.size < limit) {
        if (maxBytes != Long.MaxValue && totalMemoryUsed > maxBytes) {
          if (!arena.shouldCompact || !compactArena() || totalMemoryUsed > maxBytes) {
            return false
          }
        }
        val addr = appendToArena(payload)
        if (addr == 0L) {
          return false
        }
        heapBytesUsed += heap.ensureCapacity(heap.size + 1, limit)
        heap.push(addr, newPrefix, cmpHeapSlots)
        Platform.putInt(vb, vo + 4L, heap.size)
        Platform.putLong(vb, vo + 8L, heap.prefixes(0))
      } else {
        if (needFullCmp) {
          arena.pointToRow(heap.addrs(0), cmpRowB)
          if (comparePayloads(key, payload, cmpRowB) >= 0) {
            return true
          }
        }
        var newAddr = arena.updateRow(heap.addrs(0), payload)
        if (newAddr == 0L && arena.shouldCompact && compactArena()) {
          newAddr = arena.updateRow(heap.addrs(0), payload)
        }
        if (newAddr == 0L) {
          return false
        }
        heap.replaceRoot(newAddr, newPrefix, cmpHeapSlots)
        Platform.putLong(vb, vo + 8L, heap.prefixes(0))
        if (arena.shouldProactivelyCompact) {
          compactArena()
        }
      }
    }
    true
  }

  /**
   * Visits every surviving `(keyRow, payloadRow, prefix)` in the map destructively, freeing the
   * map's pointer array immediately and releasing map pages as consumed.
   */
  def destructiveEntryIterator(): Iterator[(UnsafeRow, UnsafeRow, Long)] = {
    peakBytes = math.max(peakBytes, totalMemoryUsed)
    val iter = map.destructiveIterator()
    val emitKey = new UnsafeRow(numKeyFields)
    val emitPayload = new UnsafeRow(numPayloadFields)
    if (limit == 1) {
      new Iterator[(UnsafeRow, UnsafeRow, Long)] {
        override def hasNext: Boolean = iter.hasNext
        override def next(): (UnsafeRow, UnsafeRow, Long) = {
          val loc = iter.next()
          emitKey.pointTo(loc.getKeyBase, loc.getKeyOffset, loc.getKeyLength)
          val prefix = if (inlineFixedTop1) {
            emitPayload.pointTo(loc.getValueBase, loc.getValueOffset, loc.getValueLength)
            if (hasPrefix) {
              readInlineBestPrefix(emitKey, loc.getValueBase, loc.getValueOffset,
                loc.getValueLength)
            } else {
              0L
            }
          } else {
            arena.pointToRow(Platform.getLong(loc.getValueBase, loc.getValueOffset), emitPayload)
            Platform.getLong(loc.getValueBase, loc.getValueOffset + 8L)
          }
          (emitKey, emitPayload, prefix)
        }
      }
    } else {
      new Iterator[(UnsafeRow, UnsafeRow, Long)] {
        private var curHeap: TopKHeap = _
        private var idx: Int = 0
        private def advance(): Boolean = {
          while (curHeap == null || idx >= curHeap.size) {
            if (!iter.hasNext) {
              curHeap = null
              return false
            }
            val loc = iter.next()
            emitKey.pointTo(loc.getKeyBase, loc.getKeyOffset, loc.getKeyLength)
            curHeap = heaps(Platform.getInt(loc.getValueBase, loc.getValueOffset))
            idx = 0
          }
          true
        }
        override def hasNext: Boolean = advance()
        override def next(): (UnsafeRow, UnsafeRow, Long) = {
          if (!hasNext) throw new NoSuchElementException
          arena.pointToRow(curHeap.addrs(idx), emitPayload)
          val p = curHeap.prefixes(idx)
          idx += 1
          (emitKey, emitPayload, p)
        }
      }
    }
  }

  def freeAll(): Unit = {
    peakBytes = math.max(peakBytes, totalMemoryUsed)
    map.free()
    if (arena != null) {
      arena.freeAll()
    }
    if (heaps != null) {
      heaps.clear()
      heapBytesUsed = 0L
    }
  }
}

private[window] object HashTopNMap {
  final val PROBE_REJECT: Int = 0
  final val PROBE_NEED_FULL_CMP: Int = 1
  final val PROBE_ACCEPT: Int = 2
}

/**
 * Per-task driver for hash-based [[PartialHash]] and [[FinalHash]] `WindowGroupLimitExec`
 * (`RowNumber`, `limit >= 1`). Uses Grace-Hash radix partitioning for O(N) spill without sorting,
 * falling back to single-partition external sort only if recursion reaches `MAX_SPILL_DEPTH`.
 */
private[window] final class HashTopNDriver(
    layout: KeyPayloadLayout,
    limit: Int,
    isPartial: Boolean,
    adaptivePartialEnabled: Boolean,
    minRows: Long,
    testMaxBytes: Long,
    taskContext: TaskContext,
    peakMemory: SQLMetric,
    spillSize: SQLMetric,
    numTasksFallBacked: SQLMetric) {

  import HashTopNDriver._
  import HashTopNMap._

  private val tmm = taskContext.taskMemoryManager()
  private val keyOperations: UnsafeRowKeyOperations =
    if (layout.binaryStableKey) null else new UnsafeRowKeyOperations(layout.keySchema)
  private val ordering =
    GenerateOrdering.generate(layout.remappedOrderSpec, layout.orderCompareAttrs)
  private val adaptive = isPartial && adaptivePartialEnabled
  private val reconstructProj = UnsafeProjection.create(layout.reconstructExprs)
  private val reconstructJoin = new JoinedRow

  private var currentMap: HashTopNMap = _
  private var activeSpill: GracePartitionSpill = _
  private val pendingPartitions = new ArrayBuffer[SpillPartition]()
  private var drainIter: Iterator[UnsafeRow] = _
  private var fallbackSorter: UnsafeExternalRowSorter = _

  private var processedRows = 0L
  private var nextCheckRow = minRows
  private var checkKeys = 0L
  private var windowKeys = 0L
  private var bypassed = false
  private var spilled = false
  private var buildFinished = false
  private var closed = false
  private var peakMemoryBytes = 0L
  private var accSpillSize = 0L

  taskContext.addTaskCompletionListener[Unit](_ => close())

  def isBypassed: Boolean = bypassed

  def reconstructRow(key: UnsafeRow, payload: UnsafeRow): UnsafeRow =
    reconstructProj.apply(reconstructJoin(key, payload))

  private def createMap(): HashTopNMap =
    new HashTopNMap(tmm, layout, limit, keyOperations, ordering, testMaxBytes)

  private def freeCurrentMap(): Unit = {
    if (currentMap != null) {
      peakMemoryBytes = math.max(peakMemoryBytes, currentMap.peakMemoryUsed)
      currentMap.freeAll()
      currentMap = null
    }
  }

  private def cleanupFallbackSorter(): Unit = {
    if (fallbackSorter != null) {
      peakMemoryBytes = math.max(peakMemoryBytes, fallbackSorter.getPeakMemoryUsage)
      accSpillSize += fallbackSorter.getSpillSize
      fallbackSorter.cleanupResources()
      fallbackSorter = null
    }
  }

  private def checkPeriodicBypass(): Unit = {
    processedRows += 1L
    if (adaptive && minRows > 0L && processedRows == nextCheckRow) {
      if (processedRows < currentMap.numKeys.toDouble * MIN_COMPACTION) {
        freezeForBypass()
      } else {
        nextCheckRow += minRows
        windowKeys = checkKeys
        checkKeys = currentMap.numKeys.toLong
      }
    }
  }

  private def shouldBypassAtSpill(): Boolean = {
    if (!adaptive || processedRows < math.max(minRows, 1L)) {
      false
    } else {
      val recentRows = processedRows - math.max(0L, nextCheckRow - 2L * minRows)
      val recentKeys = currentMap.numKeys.toLong - windowKeys
      recentRows < recentKeys.toDouble * MIN_COMPACTION_TO_SPILL
    }
  }

  private def freezeForBypass(): Unit = {
    bypassed = true
    if (currentMap != null && currentMap.numKeys > 0) {
      drainIter = mapToOutputIter(currentMap)
    } else {
      freeCurrentMap()
      drainIter = null
    }
  }

  private def mapToOutputIter(mapToDrain: HashTopNMap): Iterator[UnsafeRow] = {
    val iter = mapToDrain.destructiveEntryIterator()
    new Iterator[UnsafeRow] {
      override def hasNext: Boolean = iter.hasNext
      override def next(): UnsafeRow = {
        val (k, p, _) = iter.next()
        reconstructRow(k, p)
      }
    }
  }

  private def spillCurrentMapToPartitions(depth: Int): GracePartitionSpill = {
    spilled = true
    val spill = new GracePartitionSpill(NUM_SPILL_PARTITIONS, depth, keyOperations)
    if (currentMap != null) {
      peakMemoryBytes = math.max(peakMemoryBytes, currentMap.peakMemoryUsed)
      val iter = currentMap.destructiveEntryIterator()
      while (iter.hasNext) {
        val (k, p, prefix) = iter.next()
        spill.write(k, p, prefix)
      }
      freeCurrentMap()
    }
    spill
  }

  /** Fast probe called by WholeStageCodegen before evaluating/materializing payload columns. */
  def probe(key: UnsafeRow, hash: Int, prefix: Long): Int = {
    if (bypassed) {
      return ACTION_PASSTHROUGH
    }
    if (activeSpill != null) {
      return ACTION_SPILL
    }
    if (currentMap == null) {
      try {
        currentMap = createMap()
      } catch {
        case _: SparkOutOfMemoryError =>
          activeSpill = spillCurrentMapToPartitions(depth = 0)
          return ACTION_SPILL
      }
    }
    currentMap.probeKey(key, hash, prefix) match {
      case PROBE_REJECT =>
        checkPeriodicBypass()
        ACTION_DONE
      case PROBE_ACCEPT =>
        ACTION_ACCEPT
      case _ =>
        ACTION_FULL_CMP
    }
  }

  /**
   * Applies a materialized `(key, payload)` after [[probe]] returned [[ACTION_ACCEPT]] or
   * [[ACTION_FULL_CMP]]. Returns `true` iff spill-check bypass fired on this row.
   */
  def acceptRow(
      key: UnsafeRow,
      payload: UnsafeRow,
      prefix: Long,
      needFullCmp: Boolean): Boolean = {
    if (currentMap.applyProbed(key, payload, prefix, needFullCmp)) {
      checkPeriodicBypass()
      false
    } else if (shouldBypassAtSpill()) {
      freezeForBypass()
      true
    } else {
      activeSpill = spillCurrentMapToPartitions(depth = 0)
      activeSpill.write(key, payload, prefix)
      false
    }
  }

  def writeToSpill(key: UnsafeRow, payload: UnsafeRow, prefix: Long): Unit = {
    activeSpill.write(key, payload, prefix)
  }

  /** Finalizes the initial build pass once all child input rows have been consumed. */
  def finishBuild(): Unit = {
    buildFinished = true
    if (activeSpill != null) {
      val (parts, bytes) = activeSpill.finish()
      accSpillSize += bytes
      taskContext.taskMetrics().incDiskBytesSpilled(bytes)
      activeSpill = null
      pendingPartitions ++= parts.reverse
      loadNextPartition()
    } else if (drainIter == null && !bypassed) {
      if (currentMap != null && currentMap.numKeys > 0) {
        drainIter = mapToOutputIter(currentMap)
      } else {
        close()
      }
    } else if (drainIter == null) {
      close()
    }
  }

  /**
   * Recursively loads the next Grace-Hash spill partition into a fresh in-memory [[HashTopNMap]],
   * re-partitioning if it still exceeds memory (up to [[MAX_SPILL_DEPTH]], where a single-partition
   * external sort serves as the bounded safety net).
   */
  private def loadNextPartition(): Unit = {
    cleanupFallbackSorter()
    freeCurrentMap()
    drainIter = null
    while (drainIter == null && pendingPartitions.nonEmpty) {
      val part = pendingPartitions.remove(pendingPartitions.length - 1)
      if (part.depth >= MAX_SPILL_DEPTH) {
        drainIter = sortFallbackPartition(part)
      } else {
        var subSpill: GracePartitionSpill = null
        try {
          currentMap = createMap()
        } catch {
          case _: SparkOutOfMemoryError =>
            subSpill = spillCurrentMapToPartitions(part.depth)
        }
        GracePartitionSpill.readPartition(
            part, layout.partitionSpec.length, layout.payloadAttrs.length) { (k, p, prefix) =>
          if (subSpill != null) {
            subSpill.write(k, p, prefix)
          } else {
            val hash = if (keyOperations == null) k.hashCode() else 0
            val verdict = currentMap.probeKey(k, hash, prefix)
            if (verdict != PROBE_REJECT &&
                !currentMap.applyProbed(k, p, prefix, verdict == PROBE_NEED_FULL_CMP)) {
              subSpill = spillCurrentMapToPartitions(part.depth)
              subSpill.write(k, p, prefix)
            }
          }
        }
        if (subSpill != null) {
          val (subParts, bytes) = subSpill.finish()
          accSpillSize += bytes
          taskContext.taskMetrics().incDiskBytesSpilled(bytes)
          pendingPartitions ++= subParts.reverse
        } else if (currentMap != null && currentMap.numKeys > 0) {
          drainIter = mapToOutputIter(currentMap)
        } else {
          freeCurrentMap()
        }
      }
    }
    if (drainIter == null) {
      close()
    }
  }

  private def sortFallbackPartition(part: SpillPartition): Iterator[UnsafeRow] = {
    val sortOrder = layout.partitionSpec.map(SortOrder(_, Ascending)) ++ layout.orderSpec
    val sortOrdering = RowOrdering.create(sortOrder, layout.output)
    val boundFirst = BindReferences.bindReference(sortOrder.head, layout.output)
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
    fallbackSorter = UnsafeExternalRowSorter.create(
      DataTypeUtils.fromAttributes(layout.output), sortOrdering, prefixCmp, prefixComputer,
      tmm.pageSizeBytes(), false)
    GracePartitionSpill.readPartition(
        part, layout.partitionSpec.length, layout.payloadAttrs.length) { (k, p, _) =>
      fallbackSorter.insertRow(reconstructRow(k, p))
    }
    val sorted = fallbackSorter.sort()
    val grouping = UnsafeProjection.create(layout.partitionSpec, layout.output)
    new Iterator[UnsafeRow] {
      private var curGroup: UnsafeRow = _
      private var curCount = 0
      private var nextRow: UnsafeRow = _
      private var ready = false
      override def hasNext: Boolean = {
        while (!ready && sorted.hasNext) {
          val row = sorted.next().asInstanceOf[UnsafeRow]
          val g = grouping.apply(row)
          val same = curGroup != null &&
            (if (keyOperations == null) g == curGroup else keyOperations.areEqual(g, curGroup))
          if (!same) {
            curGroup = g.copy()
            curCount = 1
            nextRow = row
            ready = true
          } else if (curCount < limit) {
            curCount += 1
            nextRow = row
            ready = true
          }
        }
        ready
      }
      override def next(): UnsafeRow = {
        if (!hasNext) throw new NoSuchElementException
        ready = false
        nextRow
      }
    }
  }

  def hasDrainNext(): Boolean = {
    while (true) {
      if (drainIter == null) {
        return false
      }
      if (drainIter.hasNext) {
        return true
      }
      drainIter = null
      freeCurrentMap()
      cleanupFallbackSorter()
      if (buildFinished && pendingPartitions.nonEmpty) {
        loadNextPartition()
      } else {
        if (buildFinished) {
          close()
        }
        return false
      }
    }
    false
  }

  def nextDrainRow(): UnsafeRow = drainIter.next()

  def close(): Unit = {
    if (!closed) {
      closed = true
      drainIter = null
      freeCurrentMap()
      cleanupFallbackSorter()
      if (activeSpill != null) {
        activeSpill.abort()
        activeSpill = null
      }
      pendingPartitions.foreach(_.file.delete())
      pendingPartitions.clear()
      if (peakMemoryBytes > 0L) {
        peakMemory.add(peakMemoryBytes)
        taskContext.taskMetrics().incPeakExecutionMemory(peakMemoryBytes)
      }
      if (accSpillSize > 0L) {
        spillSize.add(accSpillSize)
      }
      if (spilled) {
        numTasksFallBacked += 1L
      }
    }
  }
}

private[window] object HashTopNDriver {
  final val ACTION_DONE: Int = 0
  final val ACTION_ACCEPT: Int = 1
  final val ACTION_FULL_CMP: Int = 2
  final val ACTION_PASSTHROUGH: Int = 3
  final val ACTION_SPILL: Int = 4

  private[window] val MIN_COMPACTION: Double = 1.02
  private[window] val MIN_COMPACTION_TO_SPILL: Double = 1.1
  private val NUM_SPILL_PARTITIONS: Int = 32
  private val MAX_SPILL_DEPTH: Int = 4
}

/**
 * Interpreted fallback iterator wrapping [[HashTopNDriver]] when WholeStageCodegen is disabled.
 */
private[window] final class HashTopNLimitIterator(
    input: Iterator[InternalRow],
    helper: HashTopNCodegenHelper,
    taskContext: TaskContext,
    numOutputRows: SQLMetric,
    peakMemory: SQLMetric,
    spillSize: SQLMetric,
    numTasksFallBacked: SQLMetric,
    numPassthroughRows: SQLMetric)
  extends Iterator[InternalRow] {

  import HashTopNDriver._

  private val layout = helper.layout
  private val keyProj = UnsafeProjection.create(layout.partitionSpec, layout.output)
  private val payloadProj = UnsafeProjection.create(layout.payloadAttrs, layout.output)
  private val firstOrder = BindReferences.bindReference(layout.orderSpec.head, layout.output)
  private val hasPrefix = SortPrefixUtils.getPrefixComparator(firstOrder).compare(0L, 1L) != 0
  private val prefixExpr = SortPrefix(firstOrder)
  private lazy val prefixProj = UnsafeProjection.create(Seq(prefixExpr))
  private var inputUnsafeProj: UnsafeProjection = _

  private val driver = new HashTopNDriver(
    layout, helper.limit, helper.isPartial, helper.adaptivePartialEnabled, helper.minRows,
    helper.testMaxBytes, taskContext, peakMemory, spillSize, numTasksFallBacked)

  private var built = false
  private var pendingPassThrough: UnsafeRow = _

  private def toUnsafeRow(row: InternalRow): UnsafeRow = row match {
    case u: UnsafeRow => u
    case other =>
      if (inputUnsafeProj == null) {
        inputUnsafeProj = UnsafeProjection.create(layout.output, layout.output)
      }
      inputUnsafeProj.apply(other)
  }

  private def build(): Unit = {
    built = true
    while (!driver.isBypassed && input.hasNext) {
      val row = toUnsafeRow(input.next())
      val key = keyProj.apply(row)
      val hash = if (layout.binaryStableKey) key.hashCode() else 0
      val prefix = if (!hasPrefix) {
        0L
      } else {
        val p = prefixProj.apply(row)
        if (p.isNullAt(0)) prefixExpr.nullValue else p.getLong(0)
      }
      driver.probe(key, hash, prefix) match {
        case ACTION_DONE =>
        case ACTION_ACCEPT =>
          val payload = payloadProj.apply(row)
          if (driver.acceptRow(key, payload, prefix, needFullCmp = false)) {
            pendingPassThrough = row.copy()
          }
        case ACTION_FULL_CMP =>
          val payload = payloadProj.apply(row)
          if (driver.acceptRow(key, payload, prefix, needFullCmp = true)) {
            pendingPassThrough = row.copy()
          }
        case ACTION_SPILL =>
          driver.writeToSpill(key, payloadProj.apply(row), prefix)
        case ACTION_PASSTHROUGH =>
          pendingPassThrough = row.copy()
      }
    }
    if (!driver.isBypassed) {
      driver.finishBuild()
    }
  }

  override def hasNext: Boolean = {
    if (!built) {
      build()
    }
    if (driver.hasDrainNext() || pendingPassThrough != null) {
      true
    } else if (driver.isBypassed && input.hasNext) {
      true
    } else {
      driver.finishBuild()
      driver.close()
      false
    }
  }

  override def next(): InternalRow = {
    if (!hasNext) {
      throw new NoSuchElementException
    }
    numOutputRows += 1L
    if (driver.hasDrainNext()) {
      driver.nextDrainRow()
    } else if (pendingPassThrough != null) {
      val r = pendingPassThrough
      pendingPassThrough = null
      if (numPassthroughRows != null) {
        numPassthroughRows += 1L
      }
      r
    } else {
      if (numPassthroughRows != null) {
        numPassthroughRows += 1L
      }
      toUnsafeRow(input.next())
    }
  }
}

/**
 * Serializable factory for O(K)-memory streaming grouped top-K execution ([[PartialGrouped]] /
 * [[FinalGrouped]]) when child output is already ordered by `partitionSpec` but not `orderSpec`.
 */
private[window] final class GroupedTopNCodegenHelper(
    val partitionSpec: Seq[Expression],
    val orderSpec: Seq[SortOrder],
    val output: Seq[Attribute],
    val limit: Int) extends Serializable {

  def createDriver(): GroupedTopNDriver =
    new GroupedTopNDriver(partitionSpec, orderSpec, output, limit)
}

/**
 * O(K)-memory streaming driver for [[PartialGrouped]] and [[FinalGrouped]] `WindowGroupLimitExec`.
 * Maintains only the current partition group's winning row(s) with zero-allocation double
 * buffering, emitting immediately at each group boundary without sorting or hashing.
 */
private[window] final class GroupedTopNDriver(
    partitionSpec: Seq[Expression],
    orderSpec: Seq[SortOrder],
    output: Seq[Attribute],
    limit: Int) {

  import GroupedTopNDriver._

  private val keySchema = StructType(partitionSpec.zipWithIndex.map { case (e, i) =>
    StructField(s"k$i", e.dataType, e.nullable)
  })
  private val keyOperations: UnsafeRowKeyOperations =
    if (UnsafeRowUtils.isBinaryStable(keySchema)) null else new UnsafeRowKeyOperations(keySchema)
  private val firstOrder = BindReferences.bindReference(orderSpec.head, output)
  private val prefixComparator = SortPrefixUtils.getPrefixComparator(firstOrder)
  private val hasPrefix = prefixComparator.compare(0L, 1L) != 0
  private val ordering = GenerateOrdering.generate(orderSpec, output)

  private var hasGroup = false
  private var curKey: UnsafeRow = _
  // Double-buffered slots for limit == 1 so emitted rows stay valid without per-row allocation.
  private var bestRow: UnsafeRow = _
  private var emitBuf: UnsafeRow = _
  private var bestPrefix: Long = 0L

  // Reusable max-heap buffers for limit > 1.
  private var heapRows: Array[UnsafeRow] = if (limit > 1) new Array[UnsafeRow](limit) else null
  private var emitRows: Array[UnsafeRow] = if (limit > 1) new Array[UnsafeRow](limit) else null
  private val heapPrefixes: Array[Long] = if (limit > 1) new Array[Long](limit) else null
  private var heapSize: Int = 0
  private var pendingEmitCount: Int = 0

  private def keysEqual(a: UnsafeRow, b: UnsafeRow): Boolean = {
    if (keyOperations == null) a == b else keyOperations.areEqual(a, b)
  }

  private def cmpHeap(pA: Long, rA: UnsafeRow, pB: Long, rB: UnsafeRow): Int = {
    val c = if (hasPrefix) prefixComparator.compare(pA, pB) else 0
    if (c != 0) c else ordering.compare(rA, rB)
  }

  private def copyInto(slot: UnsafeRow, src: UnsafeRow): UnsafeRow = {
    if (slot == null) {
      src.copy()
    } else {
      slot.copyFrom(src)
      slot
    }
  }

  /** Fast probe using only `key` and `prefix` before evaluating/materializing payload columns. */
  def probe(key: UnsafeRow, prefix: Long): Int = {
    if (!hasGroup || !keysEqual(curKey, key)) {
      GROUPED_NEW_GROUP
    } else if (limit > 1 && heapSize < limit) {
      GROUPED_UPDATE
    } else if (!hasPrefix) {
      GROUPED_FULL_CMP
    } else {
      val worstPrefix = if (limit == 1) bestPrefix else heapPrefixes(0)
      val c = prefixComparator.compare(prefix, worstPrefix)
      if (c > 0) GROUPED_REJECT
      else if (c < 0) GROUPED_UPDATE
      else GROUPED_FULL_CMP
    }
  }

  /**
   * Starts a new group with `(key, row, prefix)`. Returns the number of rows from the previous
   * group ready to emit via [[pendingEmitRow]] (`0` for the first group, `1` for `limit == 1`,
   * `1..limit` for `limit > 1`).
   */
  def startNewGroup(key: UnsafeRow, row: UnsafeRow, prefix: Long): Int = {
    if (!hasGroup) {
      hasGroup = true
      curKey = key.copy()
      if (limit == 1) {
        bestRow = row.copy()
        emitBuf = row.copy()
        bestPrefix = prefix
      } else {
        heapRows(0) = copyInto(heapRows(0), row)
        heapPrefixes(0) = prefix
        heapSize = 1
      }
      pendingEmitCount = 0
      0
    } else if (limit == 1) {
      val prev = bestRow
      bestRow = emitBuf
      emitBuf = prev
      curKey.copyFrom(key)
      bestRow.copyFrom(row)
      bestPrefix = prefix
      pendingEmitCount = 1
      1
    } else {
      val prevRows = heapRows
      heapRows = emitRows
      emitRows = prevRows
      pendingEmitCount = heapSize
      curKey.copyFrom(key)
      heapRows(0) = copyInto(heapRows(0), row)
      heapPrefixes(0) = prefix
      heapSize = 1
      pendingEmitCount
    }
  }

  def updateGroup(row: UnsafeRow, prefix: Long, needFullCmp: Boolean): Unit = {
    if (limit == 1) {
      if (!needFullCmp || ordering.compare(row, bestRow) < 0) {
        bestRow.copyFrom(row)
        bestPrefix = prefix
      }
    } else if (heapSize < limit) {
      val slot = copyInto(heapRows(heapSize), row)
      var i = heapSize
      heapSize += 1
      while (i > 0) {
        val p = (i - 1) >>> 1
        if (cmpHeap(prefix, slot, heapPrefixes(p), heapRows(p)) > 0) {
          heapRows(i) = heapRows(p)
          heapPrefixes(i) = heapPrefixes(p)
          i = p
        } else {
          heapRows(i) = slot
          heapPrefixes(i) = prefix
          return
        }
      }
      heapRows(0) = slot
      heapPrefixes(0) = prefix
    } else {
      if (needFullCmp && ordering.compare(row, heapRows(0)) >= 0) {
        return
      }
      val slot = copyInto(heapRows(0), row)
      var i = 0
      val half = heapSize >>> 1
      while (i < half) {
        var c = (i << 1) + 1
        val r = c + 1
        if (r < heapSize &&
            cmpHeap(heapPrefixes(r), heapRows(r), heapPrefixes(c), heapRows(c)) > 0) {
          c = r
        }
        if (cmpHeap(heapPrefixes(c), heapRows(c), prefix, slot) > 0) {
          heapRows(i) = heapRows(c)
          heapPrefixes(i) = heapPrefixes(c)
          i = c
        } else {
          heapRows(i) = slot
          heapPrefixes(i) = prefix
          return
        }
      }
      heapRows(i) = slot
      heapPrefixes(i) = prefix
    }
  }

  /** Flushes the final group once input is exhausted and returns how many rows are ready. */
  def finishLastGroup(): Int = {
    if (!hasGroup) {
      pendingEmitCount = 0
      0
    } else if (limit == 1) {
      hasGroup = false
      emitBuf = bestRow
      pendingEmitCount = 1
      1
    } else {
      hasGroup = false
      emitRows = heapRows
      pendingEmitCount = heapSize
      heapSize = 0
      pendingEmitCount
    }
  }

  def pendingEmitRow(idx: Int): UnsafeRow = {
    if (limit == 1) emitBuf else emitRows(idx)
  }
}

private[window] object GroupedTopNDriver {
  final val GROUPED_REJECT: Int = 0
  final val GROUPED_NEW_GROUP: Int = 1
  final val GROUPED_UPDATE: Int = 2
  final val GROUPED_FULL_CMP: Int = 3
}

/**
 * Partition evaluator factory for the non-codegen fallback path of [[PartialGrouped]] and
 * [[FinalGrouped]] `WindowGroupLimitExec`.
 */
private[window] class GroupedWindowGroupLimitEvaluatorFactory(
    helper: GroupedTopNCodegenHelper,
    numOutputRows: SQLMetric)
  extends PartitionEvaluatorFactory[InternalRow, InternalRow] {

  override def createEvaluator(): PartitionEvaluator[InternalRow, InternalRow] = {
    new PartitionEvaluator[InternalRow, InternalRow] {
      override def eval(
          partitionIndex: Int,
          inputs: Iterator[InternalRow]*): Iterator[InternalRow] = {
        new GroupedTopNLimitIterator(inputs.head, helper, numOutputRows)
      }
    }
  }
}

private[window] final class GroupedTopNLimitIterator(
    input: Iterator[InternalRow],
    helper: GroupedTopNCodegenHelper,
    numOutputRows: SQLMetric)
  extends Iterator[InternalRow] {

  import GroupedTopNDriver._

  private val driver = helper.createDriver()
  private val keyProj = UnsafeProjection.create(helper.partitionSpec, helper.output)
  private val firstOrder = BindReferences.bindReference(helper.orderSpec.head, helper.output)
  private val hasPrefix = SortPrefixUtils.getPrefixComparator(firstOrder).compare(0L, 1L) != 0
  private val prefixExpr = SortPrefix(firstOrder)
  private lazy val prefixProj = UnsafeProjection.create(Seq(prefixExpr))
  private var inputUnsafeProj: UnsafeProjection = _

  private var emitIdx = 0
  private var emitLimit = 0
  private var finished = false

  private def toUnsafeRow(row: InternalRow): UnsafeRow = row match {
    case u: UnsafeRow => u
    case other =>
      if (inputUnsafeProj == null) {
        inputUnsafeProj = UnsafeProjection.create(helper.output, helper.output)
      }
      inputUnsafeProj.apply(other)
  }

  private def fillEmitBuffer(): Unit = {
    while (emitIdx >= emitLimit && !finished) {
      if (!input.hasNext) {
        finished = true
        emitIdx = 0
        emitLimit = driver.finishLastGroup()
      } else {
        val row = toUnsafeRow(input.next())
        val key = keyProj.apply(row)
        val prefix = if (!hasPrefix) {
          0L
        } else {
          val p = prefixProj.apply(row)
          if (p.isNullAt(0)) prefixExpr.nullValue else p.getLong(0)
        }
        driver.probe(key, prefix) match {
          case GROUPED_REJECT =>
          case GROUPED_NEW_GROUP =>
            emitIdx = 0
            emitLimit = driver.startNewGroup(key, row, prefix)
          case GROUPED_UPDATE =>
            driver.updateGroup(row, prefix, needFullCmp = false)
          case GROUPED_FULL_CMP =>
            driver.updateGroup(row, prefix, needFullCmp = true)
        }
      }
    }
  }

  override def hasNext: Boolean = {
    if (emitIdx >= emitLimit) {
      fillEmitBuffer()
    }
    emitIdx < emitLimit
  }

  override def next(): InternalRow = {
    if (!hasNext) {
      throw new NoSuchElementException
    }
    numOutputRows += 1L
    val r = driver.pendingEmitRow(emitIdx)
    emitIdx += 1
    r
  }
}
