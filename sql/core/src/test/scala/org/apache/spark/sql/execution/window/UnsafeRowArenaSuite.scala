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

import java.util.Properties

import org.apache.spark.{SparkConf, SparkFunSuite, TaskContext, TaskContextImpl}
import org.apache.spark.executor.TaskMetrics
import org.apache.spark.memory.{TaskMemoryManager, TestMemoryManager}
import org.apache.spark.sql.catalyst.expressions.{GenericInternalRow, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}
import org.apache.spark.unsafe.types.UTF8String

/**
 * Direct, low-level tests of [[UnsafeRowArena]], independent of
 * [[HashRowNumberGroupLimitAccumulator]].
 */
class UnsafeRowArenaSuite extends SparkFunSuite {

  private val schema = StructType(
    StructField("a", IntegerType) :: StructField("b", StringType) :: Nil)
  private val projection = UnsafeProjection.create(schema)

  private def row(a: Int, b: String) =
    projection(new GenericInternalRow(Array[Any](a, UTF8String.fromString(b)))).copy()

  /**
   * Mirrors HashWindowGroupLimitSuite's forced-OOM helper: a standalone TaskMemoryManager/
   * TaskContext, not routed through SparkEnv, so this doesn't need a SharedSparkSession. Note
   * `budgetBytes` must be at least `UnsafeRowArena`'s initial page size (the constructor
   * allocates that page eagerly) for construction itself to succeed.
   */
  private def withArena[T](budgetBytes: Long = Long.MaxValue, linked: Boolean = false)
      (f: (UnsafeRowArena, TestMemoryManager) => T): T = {
    val memoryManager = new TestMemoryManager(new SparkConf(false))
    memoryManager.limit(budgetBytes)
    val taskMemoryManager = new TaskMemoryManager(memoryManager, 0)
    val prevTaskContext = TaskContext.get()
    val taskContext = new TaskContextImpl(
      stageId = 0,
      stageAttemptNumber = 0,
      partitionId = 0,
      numPartitions = 1,
      taskAttemptId = 0,
      attemptNumber = 0,
      taskMemoryManager = taskMemoryManager,
      localProperties = new Properties,
      metricsSystem = null,
      taskMetrics = TaskMetrics.empty,
      cpuAmount = 1)
    TaskContext.setTaskContext(taskContext)
    try {
      f(new UnsafeRowArena(taskMemoryManager, linked), memoryManager)
    } finally {
      if (prevTaskContext != null) {
        TaskContext.setTaskContext(prevTaskContext)
      } else {
        TaskContext.unset()
      }
    }
  }

  test("append then getRow round-trips a single row") {
    withArena() { (arena, _) =>
      val r = row(42, "hello")
      val address = arena.append(r)
      val result = arena.getRow(address, new UnsafeRow(2))
      assert(result.getInt(0) == 42)
      assert(result.getString(1) == "hello")
      arena.free()
    }
  }

  test("multiple rows at different addresses remain independently readable") {
    withArena() { (arena, _) =>
      val rows = (0 until 500).map(i => row(i, s"value-$i"))
      val addresses = rows.map(arena.append)
      val resultRow = new UnsafeRow(2)
      // Read back out of insertion order to make sure addresses aren't accidentally aliased.
      (499 to 0 by -1).foreach { i =>
        val result = arena.getRow(addresses(i), resultRow)
        assert(result.getInt(0) == i, s"row $i: expected a=$i, got a=${result.getInt(0)}")
        assert(result.getString(1) == s"value-$i")
      }
      arena.free()
    }
  }

  test("growth across many pages preserves earlier addresses") {
    // UnsafeRowArena's initial page is fixed-size (not configurable), so forcing several growth
    // cycles just means appending enough rows to exceed it several times over.
    withArena() { (arena, _) =>
      val n = 50000
      val addresses = (0 until n).map(i => arena.append(row(i, s"row-$i")))
      val resultRow = new UnsafeRow(2)
      (0 until n).foreach { i =>
        val result = arena.getRow(addresses(i), resultRow)
        assert(result.getInt(0) == i)
        assert(result.getString(1) == s"row-$i")
      }
      arena.free()
    }
  }

  test("free() is idempotent") {
    withArena() { (arena, _) =>
      arena.append(row(1, "x"))
      arena.free()
      arena.free() // must not throw
    }
  }

  test("append returns NO_NEXT (not an uncaught exception) when the task budget is exhausted") {
    // Large enough for the initial page (so construction itself succeeds) plus a little growth
    // room, but far too small for 100,000 rows with ~100-byte payloads each.
    withArena(budgetBytes = 1024 * 512) { (arena, _) =>
      val failedAt = (0 until 100000).indexWhere { i =>
        arena.append(row(i, "x" * 100)) == UnsafeRowArena.NO_NEXT
      }
      assert(failedAt >= 0, "expected append to eventually fail once the budget is exhausted")
      arena.free()
    }
  }

  test("append returns NO_NEXT (not an uncaught IllegalArgumentException) for a row at or" +
      " beyond the 256MB address-packing limit, leaving the arena usable for a normal row") {
    withArena() { (arena, _) =>
      // UnsafeRow.pointTo(Object, long, int) only validates sizeInBytes against the backing
      // array's length when baseObject is a byte[]; a null baseObject (as every off-heap
      // UnsafeRow already uses) skips that check, so this exercises append's size check --
      // which runs, and returns NO_NEXT, before ever touching the page or calling copyMemory --
      // without really allocating ~256MB.
      val oversized = new UnsafeRow(2)
      oversized.pointTo(null, 0L, 1 << 28)
      assert(arena.append(oversized) == UnsafeRowArena.NO_NEXT)
      // The failed oversized append must not have corrupted the arena's cursor/page state.
      val address = arena.append(row(1, "ok"))
      val result = arena.getRow(address, new UnsafeRow(2))
      assert(result.getInt(0) == 1 && result.getString(1) == "ok")
      arena.free()
    }
  }

  test("appendLinked chains rows via getNext, terminated by UnsafeRowArena.NO_NEXT") {
    withArena(linked = true) { (arena, _) =>
      val third = arena.appendLinked(row(3, "c"), UnsafeRowArena.NO_NEXT)
      val second = arena.appendLinked(row(2, "b"), third)
      val head = arena.appendLinked(row(1, "a"), second)

      val resultRow = new UnsafeRow(2)
      var address = head
      val seen = scala.collection.mutable.ArrayBuffer[Int]()
      while (address != UnsafeRowArena.NO_NEXT) {
        seen += arena.getRow(address, resultRow).getInt(0)
        address = arena.getNext(address)
      }
      assert(seen.toSeq == Seq(1, 2, 3))
      arena.free()
    }
  }

  // Regression test for a deep-review finding: getRowAndNext previously had no direct coverage
  // at all -- its only exercise was indirectly, via HashRankGroupLimitAccumulator.nextResultRow --
  // so a decode regression here would have had to be caught by an unrelated suite, if at all.
  test("getRowAndNext matches walking the same chain via getRow + getNext") {
    withArena(linked = true) { (arena, _) =>
      val third = arena.appendLinked(row(3, "c"), UnsafeRowArena.NO_NEXT)
      val second = arena.appendLinked(row(2, "b"), third)
      val head = arena.appendLinked(row(1, "a"), second)

      val viaGetRowAndNext = scala.collection.mutable.ArrayBuffer[(Int, String)]()
      var address = head
      val resultRow = new UnsafeRow(2)
      while (address != UnsafeRowArena.NO_NEXT) {
        address = arena.getRowAndNext(address, resultRow)
        viaGetRowAndNext += ((resultRow.getInt(0), resultRow.getString(1)))
      }

      val viaGetRowThenGetNext = scala.collection.mutable.ArrayBuffer[(Int, String)]()
      address = head
      while (address != UnsafeRowArena.NO_NEXT) {
        val r = arena.getRow(address, resultRow)
        viaGetRowThenGetNext += ((r.getInt(0), r.getString(1)))
        address = arena.getNext(address)
      }

      assert(viaGetRowAndNext.toSeq == Seq((1, "a"), (2, "b"), (3, "c")))
      assert(viaGetRowAndNext.toSeq == viaGetRowThenGetNext.toSeq)
      arena.free()
    }
  }

  // Regression test for a deep-review finding: HashRankGroupLimitAccumulator.bucketCandidates
  // re-threads an existing appendLinked chain in place via setNext (bucket-sorting candidates by
  // final slot with O(slot count) extra heap instead of copying every candidate address out into
  // an O(candidate count) buffer) -- setNext itself had no direct test coverage.
  test("setNext overwrites an existing link, letting a chain be re-threaded in place") {
    withArena(linked = true) { (arena, _) =>
      val third = arena.appendLinked(row(3, "c"), UnsafeRowArena.NO_NEXT)
      val second = arena.appendLinked(row(2, "b"), third)
      val head = arena.appendLinked(row(1, "a"), second)

      // Splice "b" out of the middle: a -> c, by pointing a directly at c instead of b.
      arena.setNext(head, third)

      val seen = scala.collection.mutable.ArrayBuffer[(Int, String)]()
      val resultRow = new UnsafeRow(2)
      var address = head
      while (address != UnsafeRowArena.NO_NEXT) {
        address = arena.getRowAndNext(address, resultRow)
        seen += ((resultRow.getInt(0), resultRow.getString(1)))
      }
      assert(seen.toSeq == Seq((1, "a"), (3, "c")),
        "setNext must overwrite the link read back by getNext/getRowAndNext, not append to it")

      // "b" (second) is now unreachable from head, but its own bytes and its own stored next
      // pointer (still -> third) are untouched -- setNext only ever overwrites the address it's
      // given, never any other node's link.
      assert(arena.getNext(second) == third,
        "setNext on one address must not disturb a different address's own next pointer")
      arena.free()
    }
  }

  test("setNext can terminate a chain by writing NO_NEXT, same as appendLinked's own sentinel") {
    withArena(linked = true) { (arena, _) =>
      val second = arena.appendLinked(row(2, "b"), UnsafeRowArena.NO_NEXT)
      val head = arena.appendLinked(row(1, "a"), second)

      arena.setNext(head, UnsafeRowArena.NO_NEXT)

      val resultRow = new UnsafeRow(2)
      val next = arena.getRowAndNext(head, resultRow)
      assert((resultRow.getInt(0), resultRow.getString(1)) == (1, "a"))
      assert(next == UnsafeRowArena.NO_NEXT, "the chain must end at head, not continue to \"b\"")
      arena.free()
    }
  }

  test("setNext throws when the arena was not constructed for linked mode") {
    withArena(linked = false) { (arena, _) =>
      val address = arena.append(row(1, "a"))
      intercept[IllegalArgumentException] {
        arena.setNext(address, UnsafeRowArena.NO_NEXT)
      }
      arena.free()
    }
  }

  test("getRowAndNext throws when the arena was not constructed for linked mode") {
    withArena(linked = false) { (arena, _) =>
      val address = arena.append(row(1, "a"))
      intercept[IllegalArgumentException] {
        arena.getRowAndNext(address, new UnsafeRow(2))
      }
      arena.free()
    }
  }

  test("getNext throws when the arena was not constructed for linked mode") {
    withArena(linked = false) { (arena, _) =>
      val address = arena.append(row(1, "a"))
      intercept[IllegalArgumentException] {
        arena.getNext(address)
      }
      arena.free()
    }
  }

  test("appendLinked throws when the arena was not constructed for linked mode") {
    withArena(linked = false) { (arena, _) =>
      intercept[IllegalArgumentException] {
        arena.appendLinked(row(1, "a"), UnsafeRowArena.NO_NEXT)
      }
      arena.free()
    }
  }

  test("append throws when the arena was constructed for linked mode") {
    withArena(linked = true) { (arena, _) =>
      intercept[IllegalArgumentException] {
        arena.append(row(1, "a"))
      }
      arena.free()
    }
  }

  test("bytesUsed reflects page allocation, not per-row growth") {
    withArena() { (arena, _) =>
      assert(arena.bytesUsed > 0, "the initial page allocation should already count as used")
      val before = arena.bytesUsed
      arena.append(row(1, "small"))
      // A single small row within the already-allocated initial page should not trigger growth.
      assert(arena.bytesUsed == before,
        "a row that fits in the current page must not change bytesUsed")
      arena.free()
    }
  }

  // Regression tests for a deep-review finding: grow()'s growth-cap clamp (commit ad8211403cb)
  // had no coverage, since every other test's page budget is many orders of magnitude below the
  // real ~17.18 GB TaskMemoryManager.MAXIMUM_PAGE_SIZE_BYTES cap the clamp guards against -- the
  // bug could only be reached by actually growing a page that large. Exercising the extracted
  // pure computeNewPageWords directly, with a small injected cap, reproduces the exact boundary
  // (doubling target exceeds the cap, but the needed amount alone does not) without allocating
  // any real memory.
  test("computeNewPageWords clamps the doubling target to the cap instead of rejecting a " +
      "request that fits under it") {
    // usedBytes=100, inputRowSize=700 -> neededNumWords = (100+700+7)/8 = 100 words, comfortably
    // under the injected 1000-word cap. Doubling the current 9000-byte page, however, would ask
    // for 2250 words -- which does exceed that cap. Before the fix, grow() used
    // math.max(needed, doubled) with no clamp on `doubled`, so this request was wrongly rejected
    // even though 100 words trivially fits under the 1000-word cap.
    assert(UnsafeRowArena.computeNewPageWords(
      neededNumWords = 100L, currentPageSizeBytes = 9000L, pageHeaderBytes = 0L,
      maxNumWords = 1000L) == Some(1000L))
  }

  test("computeNewPageWords returns None when the needed size itself exceeds the cap") {
    assert(UnsafeRowArena.computeNewPageWords(
      neededNumWords = 2000L, currentPageSizeBytes = 9000L, pageHeaderBytes = 0L,
      maxNumWords = 1000L).isEmpty)
  }

  test("computeNewPageWords returns the doubling target unclamped when it's under the cap") {
    assert(UnsafeRowArena.computeNewPageWords(
      neededNumWords = 10L, currentPageSizeBytes = 800L, pageHeaderBytes = 0L,
      maxNumWords = 1000L) == Some(200L))
  }
}
