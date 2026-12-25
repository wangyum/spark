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

/**
 * Specialized Tungsten map for a single integral / date / timestamp partition key attribute.
 * Stores `(valAddr: Long, key: Long)` directly in a [[LongArray]] (2 longs/slot) with a dedicated
 * `nullKeyValAddr` slot, avoiding `UnsafeProjection` and key serialization on the hot path.
 */
private[window] final class SingleLongTop1Map(
    arena: TungstenTop1Arena,
    keyOrdinal: Int,
    keyKind: Int,
    ordering: Ordering[InternalRow],
    numOutputFields: Int,
    initialCapacity: Int)
  extends Top1HashMap {

  import HashTop1LimitIterator._

  private var indexArray: LongArray = _
  private var capacity: Int = 0
  private var mask: Int = 0
  private var growThreshold: Int = 0
  private var entries: Int = 0
  private var nullKeyValAddr: Long = 0L

  private var flushEmittedNull: Boolean = false
  private var flushSlot: Int = 0
  private val compareRow = new UnsafeRow(numOutputFields)

  override def numEntries: Int = entries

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

  override def resetFlush(): Unit = {
    flushEmittedNull = false
    flushSlot = 0
  }

  override def nextFlushedRow(target: UnsafeRow): Boolean = {
    if (!flushEmittedNull && nullKeyValAddr != 0L) {
      flushEmittedNull = true
      arena.pointToValue(nullKeyValAddr, target)
      return true
    }
    val arr = indexArray
    if (arr == null) {
      return false
    }
    var s = flushSlot
    val cap = capacity
    while (s < cap) {
      val valAddr = arr.get(s << 1)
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
    nullKeyValAddr = 0L
  }

  private def readLongKey(row: UnsafeRow): Long = keyKind match {
    case KEY_LONG => row.getLong(keyOrdinal)
    case KEY_INT => row.getInt(keyOrdinal).toLong
    case KEY_SHORT => row.getShort(keyOrdinal).toLong
    case _ => row.getByte(keyOrdinal).toLong
  }

  private def initIndex(): Boolean = {
    val arr = arena.tryAllocateLongArray(initialCapacity << 1)
    if (arr == null) {
      return false
    }
    indexArray = arr
    capacity = initialCapacity
    mask = initialCapacity - 1
    growThreshold = initialCapacity >>> 1
    true
  }

  private def growIndex(): Boolean = {
    if (capacity >= MAX_SINGLE_LONG_CAPACITY) {
      return false
    }
    val newCap = capacity << 1
    val newArr = arena.tryAllocateLongArray(newCap << 1)
    if (newArr == null) {
      return false
    }
    val oldArr = indexArray
    val oldCap = capacity
    val newMask = newCap - 1
    var i = 0
    while (i < oldCap) {
      val oldIdx = i << 1
      val valAddr = oldArr.get(oldIdx)
      if (valAddr != 0L) {
        val k = oldArr.get(oldIdx + 1)
        var slot = mix64(k) & newMask
        while (newArr.get(slot << 1) != 0L) {
          slot = (slot + 1) & newMask
        }
        val newIdx = slot << 1
        newArr.set(newIdx, valAddr)
        newArr.set(newIdx + 1, k)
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
}

/**
 * Generic Tungsten map for multi-column, variable-length, floating-point, or collated partition
 * keys. Stores `(valAddr: Long, keyAddr: Long, hash: Long)` in a [[LongArray]] (3 longs/slot).
 */
private[window] final class GenericTop1Map(
    arena: TungstenTop1Arena,
    partitionSpec: Seq[Expression],
    output: Seq[Attribute],
    ordering: Ordering[InternalRow],
    initialCapacity: Int)
  extends Top1HashMap {

  import HashTop1LimitIterator._

  private val keyProj = UnsafeProjection.create(partitionSpec, output)
  private val keyOps: UnsafeRowKeyOperations = {
    val partitionSchema = StructType(partitionSpec.zipWithIndex.map {
      case (e, i) => StructField(s"k$i", e.dataType, e.nullable)
    })
    if (UnsafeRowUtils.isBinaryStable(partitionSchema)) null
    else new UnsafeRowKeyOperations(partitionSchema)
  }

  private var indexArray: LongArray = _
  private var capacity: Int = 0
  private var mask: Int = 0
  private var growThreshold: Int = 0
  private var entries: Int = 0
  private var flushSlot: Int = 0

  private val existingKeyRow = new UnsafeRow(partitionSpec.length)
  private val compareRow = new UnsafeRow(output.length)

  override def numEntries: Int = entries

  override def insertOrUpdate(row: UnsafeRow): Boolean = {
    if (indexArray == null && !initIndex()) {
      return false
    }

    val key = keyProj(row)
    val hash = if (keyOps == null) key.hashCode() else keyOps.hash(key)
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
        val eq = if (keyOps == null) {
          existingKeyRow.equals(key)
        } else {
          existingKeyRow.equals(key) || keyOps.areEqual(existingKeyRow, key)
        }
        if (eq) {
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

  override def resetFlush(): Unit = {
    flushSlot = 0
  }

  override def nextFlushedRow(target: UnsafeRow): Boolean = {
    val arr = indexArray
    if (arr == null) {
      return false
    }
    var s = flushSlot
    val cap = capacity
    while (s < cap) {
      val valAddr = arr.get(s * 3)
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
  }

  private def initIndex(): Boolean = {
    val arr = arena.tryAllocateLongArray(initialCapacity * 3)
    if (arr == null) {
      return false
    }
    indexArray = arr
    capacity = initialCapacity
    mask = initialCapacity - 1
    growThreshold = initialCapacity >>> 1
    true
  }

  private def growIndex(): Boolean = {
    if (capacity >= MAX_GENERIC_CAPACITY) {
      return false
    }
    val newCap = capacity << 1
    val newArr = arena.tryAllocateLongArray(newCap * 3)
    if (newArr == null) {
      return false
    }
    val oldArr = indexArray
    val oldCap = capacity
    val newMask = newCap - 1
    var i = 0
    while (i < oldCap) {
      val oldIdx = i * 3
      val valAddr = oldArr.get(oldIdx)
      if (valAddr != 0L) {
        val keyAddr = oldArr.get(oldIdx + 1)
        val hashLong = oldArr.get(oldIdx + 2)
        var slot = mix32(hashLong.toInt) & newMask
        while (newArr.get(slot * 3) != 0L) {
          slot = (slot + 1) & newMask
        }
        val newIdx = slot * 3
        newArr.set(newIdx, valAddr)
        newArr.set(newIdx + 1, keyAddr)
        newArr.set(newIdx + 2, hashLong)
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
}

/**
 * Streaming Tungsten hash-based partial top-1 iterator for `RowNumber` with `limit = 1`.
 *
 * Never spills to disk: when the bounded Tungsten arena fills or execution memory is exhausted,
 * current best rows are flushed downstream, all pages are freed, and the next batch begins. If
 * compaction (`rows / kept`, matching [[org.apache.spark.sql.internal.SQLConf
 * .ADAPTIVE_PARTIAL_AGGREGATION_MIN_COMPACTION]]) is too low, it flushes once and switches to
 * zero-copy pass-through for the remainder of the partition.
 */
private[window] final class HashTop1LimitIterator(
    input: Iterator[InternalRow],
    output: Seq[Attribute],
    partitionSpec: Seq[Expression],
    orderSpec: Seq[SortOrder],
    taskContext: TaskContext,
    maxBytes: Long,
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

  private var totalInputRows: Long = 0L
  private var totalFlushedRows: Long = 0L
  private var flushCount: Int = 0
  private var nextPeriodicCheckRow: Long = PERIODIC_BYPASS_CHECK_ROWS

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
        if (pendingRow != null) {
          nextToEmit = pendingRow
          pendingRow = null
          if (numPassthroughRows != null) {
            numPassthroughRows += 1
          }
        } else if (input.hasNext) {
          nextToEmit = input.next().asInstanceOf[UnsafeRow]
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
        totalInputRows += 1L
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
        } else {
          pendingRow = row.copy()
          totalFlushedRows += entries
          flushCount += 1
          val compaction = totalInputRows.toDouble / totalFlushedRows.toDouble
          if (totalInputRows >= ADAPTIVE_BYPASS_MIN_ROWS &&
              (compaction < FIRST_FLUSH_MIN_COMPACTION ||
                (flushCount >= MULTI_FLUSH_BYPASS_MIN_FLUSHES &&
                  compaction < MULTI_FLUSH_MIN_COMPACTION))) {
            bypass = true
          }
          if (numFlushes != null) {
            numFlushes += 1
          }
          flushing = true
          map.resetFlush()
          return
        }
      }
      if (input.hasNext && totalInputRows >= nextPeriodicCheckRow) {
        nextPeriodicCheckRow += PERIODIC_BYPASS_CHECK_ROWS
        val kept = totalFlushedRows + map.numEntries
        if (kept > 0L && totalInputRows.toDouble / kept.toDouble < PERIODIC_MIN_COMPACTION) {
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

  // Compaction ratio = processedRows / keptKeys (same convention as
  // SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_MIN_COMPACTION).
  private val ADAPTIVE_BYPASS_MIN_ROWS: Long = 10000L
  private val FIRST_FLUSH_MIN_COMPACTION: Double = 1.10
  private val MULTI_FLUSH_BYPASS_MIN_FLUSHES: Int = 2
  private val MULTI_FLUSH_MIN_COMPACTION: Double = 2.0
  private val PERIODIC_BYPASS_CHECK_ROWS: Long = 100000L
  private val PERIODIC_MIN_COMPACTION: Double = 1.05

  private[window] val KEY_BYTE = 0
  private[window] val KEY_SHORT = 1
  private[window] val KEY_INT = 2
  private[window] val KEY_LONG = 3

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
        case ByteType => KEY_BYTE
        case ShortType => KEY_SHORT
        case IntegerType | DateType | _: YearMonthIntervalType => KEY_INT
        case _ => KEY_LONG
      }
      new SingleLongTop1Map(
        arena, singleOrd, kind, ordering, output.length, computeInitialCapacity(maxBytes, 16L))
    } else {
      new GenericTop1Map(
        arena, partitionSpec, output, ordering, computeInitialCapacity(maxBytes, 24L))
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
