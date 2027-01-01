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
import org.apache.spark.memory.{SparkOutOfMemoryError, TaskMemoryManager}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Ascending, Attribute, AttributeReference, BoundReference, Expression, ExprId, JoinedRow, RowOrdering, SortOrder, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateOrdering
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.{UnsafeRowKeyOperations, UnsafeRowUtils}
import org.apache.spark.sql.execution.UnsafeExternalRowSorter
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.{BooleanType, ByteType, DateType, DayTimeIntervalType, DoubleType, FloatType, IntegerType, LongType, ShortType, StructField, StructType, TimestampNTZType, TimestampType, TimeType, YearMonthIntervalType}
import org.apache.spark.unsafe.Platform
import org.apache.spark.unsafe.map.BytesToBytesMap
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

  private val keyOrdinalByExprId: Map[ExprId, Int] = {
    output.flatMap { a =>
      if (UnsafeRowUtils.equalValuesStoredAlike(a.dataType)) {
        val idx = partitionSpec.indexWhere(_.semanticEquals(a))
        if (idx >= 0) Some(a.exprId -> idx) else None
      } else {
        None
      }
    }.toMap
  }

  val allPayloadIsOutput: Boolean = keyOrdinalByExprId.isEmpty
  val payloadAttrs: Seq[Attribute] = output.filterNot(a => keyOrdinalByExprId.contains(a.exprId))
  val isFixedPayload: Boolean = payloadAttrs.forall(a => UnsafeRow.isFixedLength(a.dataType))

  private val payloadOrdinalByExprId: Map[ExprId, Int] =
    payloadAttrs.zipWithIndex.map { case (a, i) => a.exprId -> i }.toMap

  // Expressions bound to JoinedRow(keyRow, payloadRow) that reconstruct `output` in order.
  val reconstructExprs: Seq[BoundReference] = output.map { a =>
    keyOrdinalByExprId.get(a.exprId) match {
      case Some(kIdx) =>
        BoundReference(kIdx, a.dataType, a.nullable || partitionSpec(kIdx).nullable)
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
 * Serializable configuration shared by WholeStageCodegen generated code and the interpreted
 * fallback evaluator without referencing the [[org.apache.spark.sql.execution.SparkPlan]] tree.
 */
private[window] final case class HashTopNConfig(
    layout: KeyPayloadLayout,
    limit: Int,
    isPartial: Boolean,
    minRows: Long,
    testMaxBytes: Long) {

  def createDriver(
      peakMemory: SQLMetric,
      spillSize: SQLMetric,
      numTasksSpilled: SQLMetric): HashTopNDriver = {
    val tc = TaskContext.get()
    assert(tc != null, "TaskContext must be set when executing HashTopNDriver")
    new HashTopNDriver(this, tc, peakMemory, spillSize, numTasksSpilled)
  }
}

/**
 * Partition evaluator factory for the non-codegen fallback path of hash-based [[PartialHash]] and
 * [[FinalHash]] [[WindowGroupLimitExec]] (`RowNumber`, `limit >= 1`).
 */
private[window] class HashWindowGroupLimitEvaluatorFactory(
    config: HashTopNConfig,
    numOutputRows: SQLMetric,
    peakMemory: SQLMetric,
    spillSize: SQLMetric,
    numTasksSpilled: SQLMetric,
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
          inputs.head, config, tc, numOutputRows, peakMemory, spillSize, numTasksSpilled,
          numPassthroughRows)
      }
    }
  }
}

/**
 * Grouped Top-K map built on an unmodified [[BytesToBytesMap]] with Key/Payload separation:
 *  - `limit == 1` + fixed-length payload: stores `payloadRow` inline inside `BytesToBytesMap`
 *    (zero [[RowArena]], zero indirection, direct offset prefix read).
 *  - `limit == 1` + variable-length payload: stores `[payloadAddr: Long, orderPrefix: Long]` (16B)
 *    pointing into a compactable [[RowArena]].
 *  - `limit > 1`: stores `[heapId: Int, count: Int, worstPrefix: Long]` (16B) backed by lazy-grown
 *    [[TopKHeap]]s (accounted in `TaskMemoryManager` via [[RowArena]]) and a compactable
 *    [[RowArena]].
 */
private[window] final class HashTopNMap(
    tmm: TaskMemoryManager,
    layout: KeyPayloadLayout,
    val limit: Int,
    keyOperations: UnsafeRowKeyOperations,
    ordering: => Ordering[InternalRow],
    maxBytes: Long) {

  import HashTopNMap._

  private val inlineFixedTop1: Boolean = limit == 1 && layout.isFixedPayload
  private val numKeyFields: Int = layout.partitionSpec.length
  private val numPayloadFields: Int = layout.payloadAttrs.length
  private val orderPrefix = new OrderPrefixSpec(layout.remappedOrderSpec, layout.orderCompareAttrs)

  // Direct byte offsets for reading the leading order prefix from an inline fixed-width payload
  // without `UnsafeRow.pointTo` or closure dispatch on every probe.
  private val (inlineKind: Int, inlineNullWordOff: Long, inlineNullMask: Long, inlineValOff: Long) =
    if (!inlineFixedTop1 || !orderPrefix.hasPrefix || layout.orderReferencesKey) {
      (INLINE_NONE, 0L, 0L, 0L)
    } else {
      orderPrefix.firstOrder.child match {
        case BoundReference(ord, dt, nullable) =>
          val kind = dt match {
            case LongType | TimestampType | TimestampNTZType | _: TimeType |
                _: DayTimeIntervalType => INLINE_LONG
            case IntegerType | DateType | _: YearMonthIntervalType => INLINE_INT
            case DoubleType => INLINE_DOUBLE
            case FloatType => INLINE_FLOAT
            case ShortType => INLINE_SHORT
            case ByteType => INLINE_BYTE
            case BooleanType => INLINE_BOOL
            case _ => INLINE_NONE
          }
          if (kind == INLINE_NONE) {
            (INLINE_NONE, 0L, 0L, 0L)
          } else {
            val bitSetBytes = UnsafeRow.calculateBitSetWidthInBytes(numPayloadFields)
            val nullWordOff = if (nullable) (ord >>> 6).toLong * 8L else -1L
            val nullMask = if (nullable) 1L << (ord & 63) else 0L
            (kind, nullWordOff, nullMask, bitSetBytes.toLong + ord.toLong * 8L)
          }
        case _ => (INLINE_NONE, 0L, 0L, 0L)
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
  private val arena: RowArena = if (inlineFixedTop1) {
    null
  } else {
    new RowArena(tmm, maxBytes, () => map.getTotalMemoryConsumption)
  }

  private val valueBuf = if (inlineFixedTop1) null else new Array[Long](2)
  private val cmpRowA = new UnsafeRow(numPayloadFields)
  private val cmpRowB = new UnsafeRow(numPayloadFields)
  private val joinedA = if (layout.orderReferencesKey) new JoinedRow else null
  private val joinedB = if (layout.orderReferencesKey) new JoinedRow else null
  private var lastLoc: BytesToBytesMap#Location = _
  private var activeKey: UnsafeRow = _
  private var survivingRows: Long = 0L

  def numKeys: Int = map.numKeys()

  def numSurvivingRows: Long = if (limit == 1) map.numKeys().toLong else survivingRows

  def peakMemoryUsed: Long =
    map.getPeakMemoryUsedBytes + (if (arena == null) 0L else arena.getPeakBytes)

  private def totalMemoryUsed: Long =
    map.getTotalMemoryConsumption + (if (arena == null) 0L else arena.getUsed)

  private def ensureWithinTestCap(): Boolean = {
    if (maxBytes == Long.MaxValue || totalMemoryUsed <= maxBytes) {
      true
    } else if (arena != null && arena.shouldCompact && compactArena()) {
      totalMemoryUsed <= maxBytes
    } else {
      false
    }
  }

  private def reserveHeapWithRetry(delta: Long): Boolean = {
    arena.reserveHeapBytes(delta) ||
      (arena.shouldCompact && compactArena() && arena.reserveHeapBytes(delta))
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
      val c = if (orderPrefix.hasPrefix) orderPrefix.comparator.compare(pA, pB) else 0
      if (c != 0 || orderPrefix.isExactTie(pA)) {
        c
      } else {
        arena.pointToRow(addrA, cmpRowA)
        arena.pointToRow(addrB, cmpRowB)
        comparePayloads(activeKey, cmpRowA, cmpRowB)
      }
    }

  private def readInlineBestPrefix(
      key: UnsafeRow, valBase: Object, valOff: Long, valLen: Int): Long = {
    if (inlineKind != INLINE_NONE) {
      if (inlineNullWordOff >= 0L &&
          (Platform.getLong(valBase, valOff + inlineNullWordOff) & inlineNullMask) != 0L) {
        return orderPrefix.nullValue
      }
      val off = valOff + inlineValOff
      inlineKind match {
        case INLINE_LONG => Platform.getLong(valBase, off)
        case INLINE_INT => Platform.getInt(valBase, off).toLong
        case INLINE_DOUBLE =>
          DoublePrefixComparator.computePrefix(Platform.getDouble(valBase, off))
        case INLINE_FLOAT =>
          DoublePrefixComparator.computePrefix(Platform.getFloat(valBase, off).toDouble)
        case INLINE_SHORT => Platform.getShort(valBase, off).toLong
        case INLINE_BYTE => Platform.getByte(valBase, off).toLong
        case INLINE_BOOL => if (Platform.getBoolean(valBase, off)) 1L else 0L
      }
    } else {
      cmpRowB.pointTo(valBase, valOff, valLen)
      val row: InternalRow = if (layout.orderReferencesKey) joinedB(key, cmpRowB) else cmpRowB
      orderPrefix.compute(row)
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

  private def updateInArena(oldAddr: Long, refreshAddr: => Long, payload: UnsafeRow): Long = {
    var newAddr = arena.updateRow(oldAddr, payload)
    if (newAddr == 0L && arena.shouldCompact && compactArena()) {
      newAddr = arena.updateRow(refreshAddr, payload)
    }
    newAddr
  }

  /** Probes using only `key` and `newPrefix` before payload columns are materialized. */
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
    } else if (!orderPrefix.hasPrefix) {
      PROBE_NEED_FULL_CMP
    } else {
      val bestPrefix = if (inlineFixedTop1) {
        readInlineBestPrefix(key, loc.getValueBase, loc.getValueOffset, loc.getValueLength)
      } else {
        Platform.getLong(loc.getValueBase, loc.getValueOffset + 8L)
      }
      val cmp = orderPrefix.comparator.compare(newPrefix, bestPrefix)
      if (cmp > 0) PROBE_REJECT
      else if (cmp < 0) PROBE_ACCEPT
      else if (orderPrefix.isExactTie(newPrefix)) PROBE_REJECT
      else PROBE_NEED_FULL_CMP
    }
  }

  /** Completes an insert/update for the key just probed by [[probeKey]]. */
  def applyProbed(
      key: UnsafeRow,
      payload: UnsafeRow,
      newPrefix: Long,
      needFullCmp: Boolean): Boolean = {
    val loc = lastLoc
    if (inlineFixedTop1) {
      if (!loc.isDefined) {
        if (!ensureWithinTestCap()) {
          return false
        }
        loc.append(
          key.getBaseObject, key.getBaseOffset, key.getSizeInBytes,
          payload.getBaseObject, payload.getBaseOffset, payload.getSizeInBytes)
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
        true
      }
    } else if (limit == 1) {
      applyVarLenTop1(loc, key, payload, newPrefix, needFullCmp)
    } else {
      applyTopK(loc, key, payload, newPrefix, needFullCmp)
    }
  }

  private def applyVarLenTop1(
      loc: BytesToBytesMap#Location,
      key: UnsafeRow,
      payload: UnsafeRow,
      newPrefix: Long,
      needFullCmp: Boolean): Boolean = {
    if (!loc.isDefined) {
      if (!ensureWithinTestCap()) {
        return false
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
      val newAddr = updateInArena(oldAddr, Platform.getLong(vb, vo), payload)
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
      val initCap = math.min(limit, 4)
      if (!ensureWithinTestCap() || !reserveHeapWithRetry(initCap.toLong * 16L + 48L)) {
        return false
      }
      val addr = appendToArena(payload)
      if (addr == 0L) {
        return false
      }
      val heapId = heaps.length
      // Pack (heapId: Int, count = 1: Int) into first 8 bytes, worstPrefix into second 8 bytes.
      valueBuf(0) = (heapId.toLong & 0xffffffffL) | (1L << 32)
      valueBuf(1) = newPrefix
      if (!loc.append(
          key.getBaseObject, key.getBaseOffset, key.getSizeInBytes,
          valueBuf, Platform.LONG_ARRAY_OFFSET, 16)) {
        arena.markDead(addr)
        return false
      }
      val heap = new TopKHeap(initCap)
      heap.push(addr, newPrefix, cmpHeapSlots)
      heaps += heap
      survivingRows += 1L
    } else {
      val vb = loc.getValueBase
      val vo = loc.getValueOffset
      val heap = heaps(Platform.getInt(vb, vo))
      if (heap.size < limit) {
        val growth = heap.growthBytes(heap.size + 1, limit)
        if (!ensureWithinTestCap() || !reserveHeapWithRetry(growth)) {
          return false
        }
        val addr = appendToArena(payload)
        if (addr == 0L) {
          return false
        }
        heap.ensureCapacity(heap.size + 1, limit)
        heap.push(addr, newPrefix, cmpHeapSlots)
        Platform.putInt(vb, vo + 4L, heap.size)
        Platform.putLong(vb, vo + 8L, heap.prefixes(0))
        survivingRows += 1L
      } else {
        if (needFullCmp) {
          arena.pointToRow(heap.addrs(0), cmpRowB)
          if (comparePayloads(key, payload, cmpRowB) >= 0) {
            return true
          }
        }
        val newAddr = updateInArena(heap.addrs(0), heap.addrs(0), payload)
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
   * Visits every surviving `(keyRow, payloadRow, prefix)` destructively, freeing the pointer
   * array immediately and releasing map pages as consumed.
   */
  def destructiveEntryIterator(): Iterator[(UnsafeRow, UnsafeRow, Long)] = {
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
            if (orderPrefix.hasPrefix) {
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
    map.free()
    if (arena != null) {
      arena.freeAll()
    }
    if (heaps != null) {
      heaps.clear()
    }
    survivingRows = 0L
  }
}

private[window] object HashTopNMap {
  final val PROBE_REJECT: Int = 0
  final val PROBE_NEED_FULL_CMP: Int = 1
  final val PROBE_ACCEPT: Int = 2

  private final val INLINE_NONE: Int = 0
  private final val INLINE_LONG: Int = 1
  private final val INLINE_INT: Int = 2
  private final val INLINE_DOUBLE: Int = 3
  private final val INLINE_FLOAT: Int = 4
  private final val INLINE_SHORT: Int = 5
  private final val INLINE_BYTE: Int = 6
  private final val INLINE_BOOL: Int = 7
}

/**
 * Per-task driver for hash-based [[PartialHash]] and [[FinalHash]] `WindowGroupLimitExec`
 * (`RowNumber`, `limit >= 1`). Uses Grace-Hash radix partitioning for O(N) spill without sorting,
 * falling back to single-partition external sort only on zero-progress skew or at
 * `MAX_SPILL_DEPTH`.
 */
private[window] final class HashTopNDriver(
    config: HashTopNConfig,
    taskContext: TaskContext,
    peakMemory: SQLMetric,
    spillSize: SQLMetric,
    numTasksSpilled: SQLMetric) {

  import HashTopNDriver._
  import HashTopNMap._

  private val layout = config.layout
  private val limit = config.limit
  private val isPartial = config.isPartial
  private val minRows = config.minRows
  private val tmm = taskContext.taskMemoryManager()
  private val keyOperations: UnsafeRowKeyOperations =
    if (layout.binaryStableKey) null else new UnsafeRowKeyOperations(layout.keySchema)
  private lazy val ordering =
    GenerateOrdering.generate(layout.remappedOrderSpec, layout.orderCompareAttrs)
  private lazy val reconstructProj = UnsafeProjection.create(layout.reconstructExprs)
  private lazy val reconstructJoin = new JoinedRow

  private var currentMap: HashTopNMap = _
  private var activeSpill: GracePartitionSpill = _
  private val pendingPartitions = new ArrayBuffer[SpillPartition]()
  private var drainIter: Iterator[UnsafeRow] = _
  private var fallbackSorter: UnsafeExternalRowSorter = _

  private var processedRows = 0L
  private var nextCheckRow = minRows
  private var checkSurvivingRows = 0L
  private var windowSurvivingRows = 0L
  private var bypassed = false
  private var spilled = false
  private var buildFinished = false
  private var closed = false
  private var peakMemoryBytes = 0L
  private var accSpillSize = 0L

  taskContext.addTaskCompletionListener[Unit](_ => close())

  def isBypassed: Boolean = bypassed

  def reconstructRow(key: UnsafeRow, payload: UnsafeRow): UnsafeRow =
    if (layout.allPayloadIsOutput) payload else reconstructProj.apply(reconstructJoin(key, payload))

  private def createMap(): HashTopNMap =
    new HashTopNMap(tmm, layout, limit, keyOperations, ordering, config.testMaxBytes)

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
    if (isPartial && minRows > 0L && processedRows == nextCheckRow) {
      val surviving = currentMap.numSurvivingRows
      if (processedRows < surviving.toDouble * MIN_COMPACTION) {
        freezeForBypass()
      } else {
        nextCheckRow += minRows
        windowSurvivingRows = checkSurvivingRows
        checkSurvivingRows = surviving
      }
    }
  }

  private def shouldBypassAtSpill(): Boolean = {
    if (!isPartial || processedRows < math.max(minRows, 1L)) {
      false
    } else {
      val recentRows = processedRows - math.max(0L, nextCheckRow - 2L * minRows)
      val recentSurviving = currentMap.numSurvivingRows - windowSurvivingRows
      recentRows < recentSurviving.toDouble * MIN_COMPACTION_TO_SPILL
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
   * Recursively loads the next Grace-Hash spill partition into a fresh [[HashTopNMap]],
   * re-partitioning if it still exceeds memory, or switching directly to external sort on
   * zero-progress skew or at [[MAX_SPILL_DEPTH]].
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
          if (subParts.size == 1 && subParts.head.numRecords == part.numRecords) {
            // No partitioning progress (e.g. single-key skew or single oversized row); go
            // straight to external sort instead of rewriting disk MAX_SPILL_DEPTH times.
            pendingPartitions += subParts.head.copy(depth = MAX_SPILL_DEPTH)
          } else {
            pendingPartitions ++= subParts.reverse
          }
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
    val sortPrefix = new OrderPrefixSpec(sortOrder, layout.output)
    val prefixComputer = new UnsafeExternalRowSorter.PrefixComputer {
      private val result = new UnsafeExternalRowSorter.PrefixComputer.Prefix
      override def computePrefix(row: InternalRow):
          UnsafeExternalRowSorter.PrefixComputer.Prefix = {
        result.isNull = false
        result.value = sortPrefix.compute(row)
        result
      }
    }
    fallbackSorter = UnsafeExternalRowSorter.create(
      DataTypeUtils.fromAttributes(layout.output), sortOrdering, sortPrefix.comparator,
      prefixComputer, tmm.pageSizeBytes(), false)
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
        numTasksSpilled += 1L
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
    config: HashTopNConfig,
    taskContext: TaskContext,
    numOutputRows: SQLMetric,
    peakMemory: SQLMetric,
    spillSize: SQLMetric,
    numTasksSpilled: SQLMetric,
    numPassthroughRows: SQLMetric)
  extends Iterator[InternalRow] {

  import HashTopNDriver._

  private val layout = config.layout
  private val keyProj = UnsafeProjection.create(layout.partitionSpec, layout.output)
  private val payloadProj = UnsafeProjection.create(layout.payloadAttrs, layout.output)
  private val orderPrefix = new OrderPrefixSpec(layout.orderSpec, layout.output)
  private var inputUnsafeProj: UnsafeProjection = _

  private val driver =
    new HashTopNDriver(config, taskContext, peakMemory, spillSize, numTasksSpilled)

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
      val prefix = orderPrefix.compute(row)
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
