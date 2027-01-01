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

package org.apache.spark.sql.execution

import java.util.Properties

import scala.collection.mutable
import scala.util.{Random, Try}
import scala.util.control.NonFatal

import org.mockito.Mockito._
import org.scalatest.matchers.must.Matchers
import org.scalatest.matchers.should.Matchers._

import org.apache.spark.{SparkConf, SparkFunSuite, TaskContext, TaskContextImpl}
import org.apache.spark.internal.config.MEMORY_OFFHEAP_ENABLED
import org.apache.spark.memory.{TaskMemoryManager, TestMemoryManager}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

/**
 * Test suite for [[UnsafeFixedWidthAggregationMap]].
 *
 * Use [[testWithMemoryLeakDetection]] rather than [[test]] to construct test cases.
 */
class UnsafeFixedWidthAggregationMapSuite
  extends SparkFunSuite
  with Matchers
  with SharedSparkSession {

  import UnsafeFixedWidthAggregationMap._

  private val groupKeySchema = StructType(StructField("product", StringType) :: Nil)
  private val aggBufferSchema = StructType(StructField("salePrice", IntegerType) :: Nil)
  private def emptyAggregationBuffer: InternalRow = InternalRow(0)
  private val PAGE_SIZE_BYTES: Long = 1L << 26; // 64 megabytes

  private var memoryManager: TestMemoryManager = null
  private var taskMemoryManager: TaskMemoryManager = null

  private var taskContext: TaskContext = null

  def testWithMemoryLeakDetection(name: String)(f: => Unit): Unit = {
    def cleanup(): Unit = {
      if (taskMemoryManager != null) {
        assert(taskMemoryManager.cleanUpAllAllocatedMemory() === 0)
        taskMemoryManager = null
      }
      TaskContext.unset()
    }

    test(name) {
      val conf = new SparkConf().set(MEMORY_OFFHEAP_ENABLED.key, "false")
      memoryManager = new TestMemoryManager(conf)
      taskMemoryManager = new TaskMemoryManager(memoryManager, 0)
      taskContext = mock(classOf[TaskContext])
      when(taskContext.taskMemoryManager()).thenReturn(taskMemoryManager)

      TaskContext.setTaskContext(new TaskContextImpl(
        stageId = 0,
        stageAttemptNumber = 0,
        partitionId = 0,
        numPartitions = 1,
        taskAttemptId = Random.nextInt(10000),
        attemptNumber = 0,
        taskMemoryManager = taskMemoryManager,
        localProperties = new Properties,
        metricsSystem = null))

      try {
        f
      } catch {
        case NonFatal(e) =>
          Try(cleanup())
          throw e
      }
      cleanup()
    }
  }

  private def randomStrings(n: Int): Seq[String] = {
    val rand = new Random(42)
    Seq.fill(512) {
      Seq.fill(rand.nextInt(100))(rand.nextPrintableChar()).mkString
    }.distinct
  }

  testWithMemoryLeakDetection("supported schemas") {
    assert(supportsAggregationBufferSchema(
      StructType(StructField("x", DecimalType.USER_DEFAULT) :: Nil)))
    assert(supportsAggregationBufferSchema(
      StructType(StructField("x", DecimalType.SYSTEM_DEFAULT) :: Nil)))
    assert(!supportsAggregationBufferSchema(StructType(StructField("x", StringType) :: Nil)))
    assert(
      !supportsAggregationBufferSchema(StructType(StructField("x", ArrayType(IntegerType)) :: Nil)))
  }

  testWithMemoryLeakDetection("empty map") {
    val map = new UnsafeFixedWidthAggregationMap(
      emptyAggregationBuffer,
      aggBufferSchema,
      groupKeySchema,
      taskContext,
      1024, // initial capacity,
      PAGE_SIZE_BYTES
    )
    assert(!map.iterator().next())
    map.free()
  }

  testWithMemoryLeakDetection("updating values for a single key") {
    val map = new UnsafeFixedWidthAggregationMap(
      emptyAggregationBuffer,
      aggBufferSchema,
      groupKeySchema,
      taskContext,
      1024, // initial capacity
      PAGE_SIZE_BYTES
    )
    val groupKey = InternalRow(UTF8String.fromString("cats"))
    val row = map.getAggregationBuffer(groupKey)

    // Looking up a key stores a zero-entry in the map (like Python Counters or DefaultDicts)
    assert(row != null)
    val iter = map.iterator()
    assert(iter.next())
    iter.getKey.getString(0) should be ("cats")
    iter.getValue.getInt(0) should be (0)
    assert(!iter.next())

    // Modifications to rows retrieved from the map should update the values in the map
    iter.getValue.setInt(0, 42)
    row.getInt(0) should be (42)

    map.free()
  }

  testWithMemoryLeakDetection("inserting large random keys") {
    val map = new UnsafeFixedWidthAggregationMap(
      emptyAggregationBuffer,
      aggBufferSchema,
      groupKeySchema,
      taskContext,
      128, // initial capacity
      PAGE_SIZE_BYTES
    )
    val rand = new Random(42)
    val groupKeys: Set[String] = Seq.fill(512)(rand.nextString(1024)).toSet
    groupKeys.foreach { keyString =>
      assert(map.getAggregationBuffer(InternalRow(UTF8String.fromString(keyString))) != null)
    }

    val seenKeys = new mutable.HashSet[String]
    val iter = map.iterator()
    while (iter.next()) {
      seenKeys += iter.getKey.getString(0)
    }
    assert(seenKeys.size === groupKeys.size)
    assert(seenKeys === groupKeys)
    map.free()
  }

  testWithMemoryLeakDetection("test external sorting") {
    val map = new UnsafeFixedWidthAggregationMap(
      emptyAggregationBuffer,
      aggBufferSchema,
      groupKeySchema,
      taskContext,
      128, // initial capacity
      PAGE_SIZE_BYTES
    )

    val keys = randomStrings(1024).take(512)
    keys.foreach { keyString =>
      val buf = map.getAggregationBuffer(InternalRow(UTF8String.fromString(keyString)))
      buf.setInt(0, keyString.length)
      assert(buf != null)
    }
    val sorter = map.destructAndCreateExternalSorter()

    // Add more keys to the sorter and make sure the results come out sorted.
    val additionalKeys = randomStrings(1024)
    additionalKeys.zipWithIndex.foreach { case (str, i) =>
      val buf = map.getAggregationBuffer(InternalRow(UTF8String.fromString(str)))
      buf.setInt(0, str.length)

      if ((i % 100) == 0) {
        val sorter2 = map.destructAndCreateExternalSorter()
        sorter.merge(sorter2)
      }
    }
    val sorter2 = map.destructAndCreateExternalSorter()
    sorter.merge(sorter2)

    val out = new scala.collection.mutable.ArrayBuffer[String]
    val iter = sorter.sortedIterator()
    while (iter.next()) {
      // At here, we also test if copy is correct.
      val key = iter.getKey.copy()
      val value = iter.getValue.copy()
      assert(key.getString(0).length === value.getInt(0))
      out += key.getString(0)
    }

    assert(out === (keys ++ additionalKeys).sorted)
    map.free()
  }

  testWithMemoryLeakDetection("test external sorting with an empty map") {

    val map = new UnsafeFixedWidthAggregationMap(
      emptyAggregationBuffer,
      aggBufferSchema,
      groupKeySchema,
      taskContext,
      128, // initial capacity
      PAGE_SIZE_BYTES
    )
    val sorter = map.destructAndCreateExternalSorter()

    // Add more keys to the sorter and make sure the results come out sorted.
    val additionalKeys = randomStrings(1024)
    additionalKeys.zipWithIndex.foreach { case (str, i) =>
      val buf = map.getAggregationBuffer(InternalRow(UTF8String.fromString(str)))
      buf.setInt(0, str.length)

      if ((i % 100) == 0) {
        val sorter2 = map.destructAndCreateExternalSorter()
        sorter.merge(sorter2)
      }
    }
    val sorter2 = map.destructAndCreateExternalSorter()
    sorter.merge(sorter2)

    val out = new scala.collection.mutable.ArrayBuffer[String]
    val iter = sorter.sortedIterator()
    while (iter.next()) {
      // At here, we also test if copy is correct.
      val key = iter.getKey.copy()
      val value = iter.getValue.copy()
      assert(key.getString(0).length === value.getInt(0))
      out += key.getString(0)
    }

    assert(out === additionalKeys.sorted)
    map.free()
  }

  testWithMemoryLeakDetection("test external sorting with empty records") {

    val map = new UnsafeFixedWidthAggregationMap(
      emptyAggregationBuffer,
      StructType(Nil),
      StructType(Nil),
      taskContext,
      128, // initial capacity
      PAGE_SIZE_BYTES
    )
    (1 to 10).foreach { i =>
      val buf = map.getAggregationBuffer(UnsafeRow.createFromByteArray(0, 0))
      assert(buf != null)
    }

    // Convert the map into a sorter. Right now, it contains one record.
    val sorter = map.destructAndCreateExternalSorter()

    // Add more keys to the sorter and make sure the results come out sorted.
    (1 to 4096).foreach { i =>
      map.getAggregationBufferFromUnsafeRow(UnsafeRow.createFromByteArray(0, 0))

      if ((i % 100) == 0) {
        val sorter2 = map.destructAndCreateExternalSorter()
        sorter.merge(sorter2)
      }
    }
    val sorter2 = map.destructAndCreateExternalSorter()
    sorter.merge(sorter2)

    var count = 0
    val iter = sorter.sortedIterator()
    while (iter.next()) {
      // At here, we also test if copy is correct.
      iter.getKey.copy()
      iter.getValue.copy()
      count += 1
    }

    // 1 record per map, spilled 42 times.
    assert(count === 42)
    map.free()
  }

  testWithMemoryLeakDetection("convert to external sorter under memory pressure (SPARK-10474)") {
    val pageSize = 4096
    val map = new UnsafeFixedWidthAggregationMap(
      emptyAggregationBuffer,
      aggBufferSchema,
      groupKeySchema,
      taskContext,
      128, // initial capacity
      pageSize
    )

    val rand = new Random(42)
    for (i <- 1 to 100) {
      val str = rand.nextString(1024)
      val buf = map.getAggregationBuffer(InternalRow(UTF8String.fromString(str)))
      buf.setInt(0, str.length)
    }
    // Simulate running out of space
    memoryManager.limit(0)
    val str = rand.nextString(1024)
    val buf = map.getAggregationBuffer(InternalRow(UTF8String.fromString(str)))
    assert(buf == null)

    // Convert the map into a sorter. This used to fail before the fix for SPARK-10474
    // because we would try to acquire space for the in-memory sorter pointer array before
    // actually releasing the pages despite having spilled all of them.
    var sorter: UnsafeKVExternalSorter = null
    try {
      sorter = map.destructAndCreateExternalSorter()
      map.free()
    } finally {
      if (sorter != null) {
        sorter.cleanupResources()
      }
    }
  }

  testWithMemoryLeakDetection("convert to external sorter after fail to grow (SPARK-19500)") {
    val pageSize = 4096000
    val map = new UnsafeFixedWidthAggregationMap(
      emptyAggregationBuffer,
      aggBufferSchema,
      groupKeySchema,
      taskContext,
      128, // initial capacity
      pageSize
    )

    val rand = new Random(42)
    for (i <- 1 to 63) {
      val str = rand.nextString(1024)
      val buf = map.getAggregationBuffer(InternalRow(UTF8String.fromString(str)))
      buf.setInt(0, str.length)
    }
    // Simulate running out of space
    memoryManager.limit(0)
    var str = rand.nextString(1024)
    var buf = map.getAggregationBuffer(InternalRow(UTF8String.fromString(str)))
    assert(buf != null)
    str = rand.nextString(1024)
    buf = map.getAggregationBuffer(InternalRow(UTF8String.fromString(str)))
    assert(buf == null)

    // Convert the map into a sorter. This used to fail before the fix for SPARK-10474
    // because we would try to acquire space for the in-memory sorter pointer array before
    // actually releasing the pages despite having spilled all of them.
    var sorter: UnsafeKVExternalSorter = null
    try {
      sorter = map.destructAndCreateExternalSorter()
      map.free()
    } finally {
      if (sorter != null) {
        sorter.cleanupResources()
      }
    }
  }

  // Maps with a variable-length buffer, replaced as a whole (see ReplacingBufferAggregate).
  private val stringBufferSchema = StructType(StructField("s", StringType) :: Nil)
  private val keyProjection = UnsafeProjection.create(groupKeySchema)
  private val bufferProjection = UnsafeProjection.create(stringBufferSchema)

  private def newReplacingMap(pageSize: Long = PAGE_SIZE_BYTES): UnsafeFixedWidthAggregationMap = {
    new UnsafeFixedWidthAggregationMap(
      InternalRow(UTF8String.fromString("")),
      stringBufferSchema,
      groupKeySchema,
      taskContext,
      1,
      pageSize)
  }

  private def key(k: String): UnsafeRow =
    keyProjection(InternalRow(UTF8String.fromString(k))).copy()

  private def buffer(v: String): UnsafeRow =
    bufferProjection(InternalRow(UTF8String.fromString(v))).copy()

  testWithMemoryLeakDetection("a lookup of an existing key forgets the pending key of a new one") {
    val map = newReplacingMap()
    assert(map.getAggregationBufferForReplace(key("a")) != null)
    assert(map.replaceAggregationBuffer(buffer("first")) != null)
    // "b" is new: it is pending, until another lookup moves on
    map.getAggregationBufferForReplace(key("b"))
    assert(map.hasPendingKey)
    val existing = map.getAggregationBufferFromUnsafeRow(key("a"))
    assert(existing.getUTF8String(0).toString === "first")
    assert(!map.hasPendingKey)
    // the replacement goes to "a", it must not insert "b"
    assert(map.replaceAggregationBuffer(buffer("second, longer")) != null)
    val iter = map.iterator()
    val found = mutable.Map[String, String]()
    while (iter.next()) {
      found(iter.getKey.getUTF8String(0).toString) = iter.getValue.getUTF8String(0).toString
    }
    assert(found === Map("a" -> "second, longer"))
    map.free()
  }

  testWithMemoryLeakDetection("a map with pages of dead buffers is sorted without errors") {
    // Key "k" gets ever longer buffers: whole pages hold only dead versions of it, the other keys
    // are live in the first page.
    val map = newReplacingMap(pageSize = 4096)
    for (i <- 0 until 20) {
      assert(map.getAggregationBufferForReplace(key(s"other$i")) != null)
      assert(map.replaceAggregationBuffer(buffer(s"v$i")) != null)
    }
    map.getAggregationBufferForReplace(key("k"))
    for (i <- 1 to 150) {
      assert(map.replaceAggregationBuffer(buffer("x" * (8 * i))) != null)
      map.getAggregationBufferFromUnsafeRow(key("k"))
    }
    val sorter = map.destructAndCreateExternalSorter()
    val iter = sorter.sortedIterator()
    val found = mutable.Map[String, String]()
    while (iter.next()) {
      found(iter.getKey.getUTF8String(0).toString) = iter.getValue.getUTF8String(0).toString
    }
    assert(found.size === 21)
    assert(found("k") === "x" * (8 * 150))
    assert(found("other7") === "v7")
    sorter.cleanupResources()
    map.free()
  }

  testWithMemoryLeakDetection("the in-memory sorted iterator sorts by key, frees the map") {
    val map = newReplacingMap(pageSize = 4096)
    val keys = scala.util.Random.shuffle((0 until 300).toList)
    keys.foreach { i =>
      map.getAggregationBufferForReplace(key(f"key$i%04d"))
      assert(map.replaceAggregationBuffer(buffer("a" * (i % 7))) != null)
    }
    // dead buffers in between
    keys.take(100).foreach { i =>
      map.getAggregationBufferFromUnsafeRow(key(f"key$i%04d"))
      assert(map.replaceAggregationBuffer(buffer("b" * (20 + i % 5))) != null)
    }
    val iter = map.inMemorySortedIterator()
    assert(iter != null)
    val out = mutable.ArrayBuffer[(String, String)]()
    while (iter.next()) {
      out += iter.getKey.getUTF8String(0).toString -> iter.getValue.getUTF8String(0).toString
    }
    assert(out.map(_._1) === (0 until 300).map(i => f"key$i%04d"))
    val replaced = keys.take(100).toSet
    out.foreach { case (k, v) =>
      val i = k.stripPrefix("key").toInt
      assert(v === (if (replaced(i)) "b" * (20 + i % 5) else "a" * (i % 7)))
    }
  }

  testWithMemoryLeakDetection("the in-memory sorted iterator of an empty map, closed early") {
    val empty = newReplacingMap()
    val it0 = empty.inMemorySortedIterator()
    assert(it0 != null && !it0.next())
    val map = newReplacingMap(pageSize = 4096)
    (0 until 50).foreach { i =>
      map.getAggregationBufferForReplace(key(s"k$i"))
      map.replaceAggregationBuffer(buffer("v"))
    }
    val iter = map.inMemorySortedIterator()
    assert(iter.next())
    iter.close()
  }

  testWithMemoryLeakDetection("a map that is mostly dead records asks to be spilled") {
    val map = newReplacingMap(pageSize = 4L << 20)
    map.getAggregationBufferForReplace(key("k"))
    assert(map.replaceAggregationBuffer(buffer("a")) != null)
    // every buffer has another size than the last one: the previous record is dead
    var i = 1
    var refused = false
    while (!refused && i < 200) {
      map.getAggregationBufferFromUnsafeRow(key("k"))
      refused = map.replaceAggregationBuffer(buffer("x" * (1 << 20) + "y" * i)) == null
      i += 1
    }
    assert(refused, "the dead records were never reported")
    // 16MB of dead records at least, not the whole memory
    assert(map.getPeakMemoryUsedBytes > (16L << 20))
    val sorter = map.destructAndCreateExternalSorter()
    val iter = sorter.sortedIterator()
    assert(iter.next() && iter.getKey.getUTF8String(0).toString === "k")
    assert(iter.getValue.getUTF8String(0).numBytes() >= (1 << 20))
    assert(!iter.next())
    // the emptied map takes the buffer
    map.getAggregationBufferForReplace(key("k"))
    assert(map.replaceAggregationBuffer(buffer("x" * 100)) != null)
    sorter.cleanupResources()
    map.free()
  }
}
