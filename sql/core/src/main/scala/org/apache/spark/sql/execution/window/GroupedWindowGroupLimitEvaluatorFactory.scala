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

import org.apache.spark.{PartitionEvaluator, PartitionEvaluatorFactory, SparkException}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, SortOrder, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.codegen.GenerateOrdering
import org.apache.spark.sql.catalyst.util.{UnsafeRowKeyOperations, UnsafeRowUtils}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.types.{StructField, StructType}

/**
 * Serializable configuration for O(K)-memory streaming grouped top-K execution
 * ([[PartialGrouped]] / [[FinalGrouped]]) when child output is already grouped by `partitionSpec`.
 * `keyOrder` encodes the promised monotonic ordering of `partitionSpec` keys (bound to key
 * ordinals) so [[GroupedTopNDriver]] verifies at every group boundary that keys never move
 * backwards.
 */
private[window] final case class GroupedTopNConfig(
    partitionSpec: Seq[Expression],
    orderSpec: Seq[SortOrder],
    output: Seq[Attribute],
    limit: Int,
    keyOrder: Seq[SortOrder]) {

  def createDriver(): GroupedTopNDriver = new GroupedTopNDriver(this)
}

/**
 * O(K)-memory streaming driver for [[PartialGrouped]] and [[FinalGrouped]] `WindowGroupLimitExec`.
 * Maintains only the current partition group's winning row(s) with zero-allocation double
 * buffering (and lazily-grown heap arrays for `limit > 1`), emitting immediately at each group
 * boundary without sorting or hashing while guarding against out-of-order key regressions.
 */
private[window] final class GroupedTopNDriver(config: GroupedTopNConfig) {

  import GroupedTopNDriver._

  private val limit = config.limit
  private val keySchema = StructType(config.partitionSpec.zipWithIndex.map { case (e, i) =>
    StructField(s"k$i", e.dataType, e.nullable)
  })
  private val keyOperations: UnsafeRowKeyOperations =
    if (UnsafeRowUtils.isBinaryStable(keySchema)) null else new UnsafeRowKeyOperations(keySchema)
  private val keyOrdering: Ordering[InternalRow] =
    if (config.keyOrder.nonEmpty) GenerateOrdering.generate(config.keyOrder) else null
  private val orderPrefix = new OrderPrefixSpec(config.orderSpec, config.output)
  private lazy val ordering = GenerateOrdering.generate(config.orderSpec, config.output)

  private var hasGroup = false
  private var curKey: UnsafeRow = _
  // Double-buffered slots for limit == 1 so emitted rows stay valid without per-row allocation.
  private var bestRow: UnsafeRow = _
  private var emitBuf: UnsafeRow = _
  private var bestPrefix: Long = 0L

  // Lazily-grown reusable max-heap buffers for limit > 1 (avoids O(limit) upfront allocation).
  private val initHeapCap = if (limit > 1) math.min(limit, INITIAL_HEAP_CAP) else 0
  private var heapRows: Array[UnsafeRow] =
    if (limit > 1) new Array[UnsafeRow](initHeapCap) else null
  private var emitRows: Array[UnsafeRow] =
    if (limit > 1) new Array[UnsafeRow](initHeapCap) else null
  private var heapPrefixes: Array[Long] =
    if (limit > 1) new Array[Long](initHeapCap) else null
  private var heapSize: Int = 0

  private def ensureHeapCapacity(needed: Int): Unit = {
    if (heapRows.length < needed) {
      val newCap = math.min(limit, math.max(needed, heapRows.length * 2))
      heapRows = java.util.Arrays.copyOf(heapRows, newCap)
    }
    if (heapPrefixes.length < needed) {
      val newCap = math.min(limit, math.max(needed, heapPrefixes.length * 2))
      heapPrefixes = java.util.Arrays.copyOf(heapPrefixes, newCap)
    }
  }

  private def keysEqual(a: UnsafeRow, b: UnsafeRow): Boolean =
    if (keyOperations == null) a == b else keyOperations.areEqual(a, b)

  private def cmpHeap(pA: Long, rA: UnsafeRow, pB: Long, rB: UnsafeRow): Int = {
    val c = if (orderPrefix.hasPrefix) orderPrefix.comparator.compare(pA, pB) else 0
    if (c != 0 || orderPrefix.isExactTie(pA)) c else ordering.compare(rA, rB)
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
    } else if (!orderPrefix.hasPrefix) {
      GROUPED_FULL_CMP
    } else {
      val worstPrefix = if (limit == 1) bestPrefix else heapPrefixes(0)
      val c = orderPrefix.comparator.compare(prefix, worstPrefix)
      if (c > 0) GROUPED_REJECT
      else if (c < 0) GROUPED_UPDATE
      else if (orderPrefix.isExactTie(prefix)) GROUPED_REJECT
      else GROUPED_FULL_CMP
    }
  }

  /**
   * Starts a new group with `(key, row, prefix)`. Verifies key monotonicity against `curKey` so
   * an unexpected out-of-order input fails fast instead of silently emitting duplicate groups.
   * Returns the number of rows from the previous group ready to emit via [[pendingEmitRow]].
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
      0
    } else {
      if (keyOrdering != null && keyOrdering.compare(curKey, key) > 0) {
        throw SparkException.internalError(
          "Input to grouped WindowGroupLimitExec is not ordered by its required partition keys.")
      }
      if (limit == 1) {
        val prev = bestRow
        bestRow = emitBuf
        emitBuf = prev
        curKey.copyFrom(key)
        bestRow.copyFrom(row)
        bestPrefix = prefix
        1
      } else {
        val prevRows = heapRows
        heapRows = emitRows
        emitRows = prevRows
        val prevSize = heapSize
        curKey.copyFrom(key)
        heapRows(0) = copyInto(heapRows(0), row)
        heapPrefixes(0) = prefix
        heapSize = 1
        prevSize
      }
    }
  }

  def updateGroup(row: UnsafeRow, prefix: Long, needFullCmp: Boolean): Unit = {
    if (limit == 1) {
      if (!needFullCmp || ordering.compare(row, bestRow) < 0) {
        bestRow.copyFrom(row)
        bestPrefix = prefix
      }
    } else if (heapSize < limit) {
      ensureHeapCapacity(heapSize + 1)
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
      0
    } else if (limit == 1) {
      hasGroup = false
      emitBuf = bestRow
      1
    } else {
      hasGroup = false
      emitRows = heapRows
      val count = heapSize
      heapSize = 0
      count
    }
  }

  def pendingEmitRow(idx: Int): UnsafeRow =
    if (limit == 1) emitBuf else emitRows(idx)
}

private[window] object GroupedTopNDriver {
  final val GROUPED_REJECT: Int = 0
  final val GROUPED_NEW_GROUP: Int = 1
  final val GROUPED_UPDATE: Int = 2
  final val GROUPED_FULL_CMP: Int = 3

  private val INITIAL_HEAP_CAP: Int = 16
}

/**
 * Partition evaluator factory for the non-codegen fallback path of [[PartialGrouped]] and
 * [[FinalGrouped]] `WindowGroupLimitExec`.
 */
private[window] class GroupedWindowGroupLimitEvaluatorFactory(
    config: GroupedTopNConfig,
    numOutputRows: SQLMetric)
  extends PartitionEvaluatorFactory[InternalRow, InternalRow] {

  override def createEvaluator(): PartitionEvaluator[InternalRow, InternalRow] = {
    new PartitionEvaluator[InternalRow, InternalRow] {
      override def eval(
          partitionIndex: Int,
          inputs: Iterator[InternalRow]*): Iterator[InternalRow] = {
        new GroupedTopNLimitIterator(inputs.head, config, numOutputRows)
      }
    }
  }
}

private[window] final class GroupedTopNLimitIterator(
    input: Iterator[InternalRow],
    config: GroupedTopNConfig,
    numOutputRows: SQLMetric)
  extends Iterator[InternalRow] {

  import GroupedTopNDriver._

  private val driver = config.createDriver()
  private val keyProj = UnsafeProjection.create(config.partitionSpec, config.output)
  private val orderPrefix = new OrderPrefixSpec(config.orderSpec, config.output)
  private var inputUnsafeProj: UnsafeProjection = _

  private var emitIdx = 0
  private var emitLimit = 0
  private var finished = false

  private def toUnsafeRow(row: InternalRow): UnsafeRow = row match {
    case u: UnsafeRow => u
    case other =>
      if (inputUnsafeProj == null) {
        inputUnsafeProj = UnsafeProjection.create(config.output, config.output)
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
        val prefix = orderPrefix.compute(row)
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
