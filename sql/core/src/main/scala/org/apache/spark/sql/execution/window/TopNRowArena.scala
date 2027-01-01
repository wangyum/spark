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

import org.apache.spark.SparkEnv
import org.apache.spark.memory.{MemoryConsumer, SparkOutOfMemoryError, TaskMemoryManager}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, BindReferences, SortOrder, SortPrefix, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.execution.SortPrefixUtils
import org.apache.spark.sql.types.{AnsiIntervalType, BooleanType, ByteType, DateType, DayTimeIntervalType, Decimal, DecimalType, DoubleType, FloatType, IntegerType, LongType, ShortType, TimestampNTZType, TimestampType, TimeType}
import org.apache.spark.storage.{BlockId, BlockManager}
import org.apache.spark.unsafe.Platform
import org.apache.spark.unsafe.array.ByteArrayMethods
import org.apache.spark.unsafe.hash.Murmur3_x86_32
import org.apache.spark.unsafe.memory.MemoryBlock
import org.apache.spark.util.collection.unsafe.sort.PrefixComparator

/**
 * Shared prefix extraction and comparison metadata for the leading `orderSpec` expression of
 * hash-based and grouped streaming `WindowGroupLimitExec`. Also detects when a single-column
 * `orderSpec` is represented losslessly by its 64-bit [[SortPrefix]] so ties can be rejected
 * immediately without materializing payloads or invoking `GenerateOrdering`.
 */
private[window] final class OrderPrefixSpec(
    val orderSpec: Seq[SortOrder],
    val inputAttrs: Seq[Attribute]) {

  val firstOrder: SortOrder = BindReferences.bindReference(orderSpec.head, inputAttrs)
  val comparator: PrefixComparator = SortPrefixUtils.getPrefixComparator(firstOrder)
  val hasPrefix: Boolean = comparator.compare(0L, 1L) != 0
  val expr: SortPrefix = SortPrefix(firstOrder)
  val nullValue: Long = expr.nullValue

  val isExactPrefix: Boolean = orderSpec.length == 1 && hasPrefix &&
    (firstOrder.dataType match {
      case BooleanType | ByteType | ShortType | IntegerType | LongType | DateType |
          TimestampType | TimestampNTZType | _: TimeType | FloatType | DoubleType |
          _: AnsiIntervalType => true
      case dt: DecimalType if dt.precision < Decimal.MAX_LONG_DIGITS => true
      case _ => false
    })

  // For nullable 64-bit integer-domain types, `nullValue` (Long.MinValue/MaxValue) overlaps
  // a valid non-null value, so ties on `nullValue` fall back to full comparison.
  val nullValueCanCollide: Boolean = firstOrder.child.nullable && (firstOrder.dataType match {
    case LongType | TimestampType | TimestampNTZType | _: TimeType | _: DayTimeIntervalType => true
    case _ => false
  })

  private lazy val proj: UnsafeProjection = UnsafeProjection.create(Seq(expr))

  def compute(row: InternalRow): Long = {
    if (!hasPrefix) {
      0L
    } else {
      val p = proj.apply(row)
      if (p.isNullAt(0)) nullValue else p.getLong(0)
    }
  }

  /** Returns true iff `comparator.compare(prefix, other) == 0` proves an exact full-order tie. */
  def isExactTie(prefix: Long): Boolean =
    isExactPrefix && (!nullValueCanCollide || prefix != nullValue)
}

private[window] final case class SpillPartition(
    blockId: BlockId,
    file: File,
    depth: Int,
    numRecords: Long)

/**
 * Grace-Hash (radix-partitioned) spill writer/reader backed by Spark's [[BlockManager]] and
 * [[org.apache.spark.serializer.SerializerManager]]. Routes spilled `(key, payload, prefix)`
 * records into `numPartitions` sequential temp files using level-salted hashing, avoiding
 * external sorting and large memory reserves on spill.
 */
private[window] final class GracePartitionSpill(
    numPartitions: Int,
    depth: Int,
    keyOperations: org.apache.spark.sql.catalyst.util.UnsafeRowKeyOperations) {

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
  private val offHeapCopyBuf = new Array[Byte](4096)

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

  def write(key: UnsafeRow, payload: UnsafeRow, prefix: Long): Unit = {
    val p = partitionFor(key)
    val out = ensureStream(p)
    val kLen = key.getSizeInBytes
    val pLen = payload.getSizeInBytes
    out.writeInt(kLen)
    out.writeInt(pLen)
    out.writeLong(prefix)
    if (kLen > 0) key.writeToStream(out, offHeapCopyBuf)
    if (pLen > 0) payload.writeToStream(out, offHeapCopyBuf)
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
        bytesSpilled += files(p).length()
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
 * rows for `limit > 1`), plus chunked execution-memory accounting for [[TopKHeap]] arrays.
 * Supports ON_HEAP and OFF_HEAP modes, in-place updates when `newSize <= allocSize`, and
 * crash-safe in-memory compaction to reclaim dead rows without spilling.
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
  private var trackedHeapReserved: Long = 0L
  private var trackedHeapUsed: Long = 0L
  private var peakBytes: Long = 0L

  override def spill(size: Long, trigger: MemoryConsumer): Long = 0L

  def getPeakBytes: Long = peakBytes

  def shouldCompact: Boolean = deadBytes > 0L && deadBytes >= liveBytes

  def shouldProactivelyCompact: Boolean =
    deadBytes >= proactiveCompactMinDeadBytes && deadBytes >= liveBytes

  /**
   * Accounts `delta` bytes of Java heap arrays (used by [[TopKHeap]]) against
   * [[TaskMemoryManager]] in 64 KiB chunks to avoid lock contention while preventing unbounded
   * heap growth in production when `limit > 1`.
   */
  def reserveHeapBytes(delta: Long): Boolean = {
    if (delta <= 0L) {
      return true
    }
    val neededTotal = trackedHeapUsed + delta
    if (neededTotal <= trackedHeapReserved) {
      trackedHeapUsed = neededTotal
      return true
    }
    val shortfall = neededTotal - trackedHeapReserved
    val request = if (maxBytes == Long.MaxValue) {
      math.max(HEAP_RESERVE_CHUNK_BYTES, shortfall)
    } else {
      val rem = maxBytes - (getUsed + externalBytesUsed())
      if (rem < shortfall) {
        return false
      }
      math.min(rem, math.max(math.min(HEAP_RESERVE_CHUNK_BYTES, maxBytes / 8L), shortfall))
    }
    val granted = acquireMemory(request)
    if (granted < shortfall) {
      if (granted > 0L) {
        freeMemory(granted)
      }
      false
    } else {
      trackedHeapReserved += granted
      trackedHeapUsed = neededTotal
      peakBytes = math.max(peakBytes, getUsed)
      true
    }
  }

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
   * Retains both old and new pages on mid-compaction OOM so every slot remains valid.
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

      var ok = true
      if (curPage == null || curCursor + recordBytes > curEnd) {
        val minReq = 8L + recordBytes
        val page = allocBlock(
          math.max(minReq, nextSize), minReq, oldPages.length + newPages.length,
          externalBytesUsed() + trackedHeapReserved + newAllocBytes)
        if (page == null) {
          aborted = true
          ok = false
        } else {
          newPages += page
          newAllocBytes += page.size()
          curPage = page
          curCursor = page.getBaseOffset + 8L
          curEnd = page.getBaseOffset + page.size()
          nextSize = math.min(maxDataPageSize, nextSize * 2L)
        }
      }
      if (ok) {
        val newAddr = writeRecord(curPage, curCursor, oldBase, oldOff + 8L, rowSize, allocSize)
        curCursor += recordBytes
        updateAddr(newAddr)
        newLiveBytes += recordBytes
        migratedOldBytes += 8L + oldAllocSize
      }
      ok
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
    if (trackedHeapReserved > 0L) {
      freeMemory(trackedHeapReserved)
      trackedHeapReserved = 0L
    }
    trackedHeapUsed = 0L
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
  private val HEAP_RESERVE_CHUNK_BYTES: Long = 64L * 1024L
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

  def growthBytes(needed: Int, maxCap: Int): Long = {
    if (addrs.length >= needed) {
      0L
    } else {
      val newCap = math.min(maxCap, math.max(needed, addrs.length * 2))
      (newCap - addrs.length).toLong * 16L
    }
  }

  def ensureCapacity(needed: Int, maxCap: Int): Unit = {
    if (addrs.length < needed) {
      val newCap = math.min(maxCap, math.max(needed, addrs.length * 2))
      addrs = java.util.Arrays.copyOf(addrs, newCap)
      prefixes = java.util.Arrays.copyOf(prefixes, newCap)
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
