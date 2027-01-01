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

import java.util.concurrent.{Callable, Executors, TimeUnit, TimeoutException}

import org.apache.spark.{SparkConf, SparkContext, SparkException, SparkFunSuite}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.internal.SQLConf

/**
 * The TopOne aggregate with a hash map that has (almost) no memory: buffers that are replaced
 * by larger ones, spills with several runs per key, and a buffer that does not fit at all.
 */
class TopOneMemoryPressureSuite extends SparkFunSuite {

  private def withSession(testingMemory: Long)(f: SparkSession => Unit): Unit = {
    val conf = new SparkConf(false)
      .setMaster("local[1]")
      .setAppName("TopOneMemoryPressureSuite")
      .set("spark.testing.memory", testingMemory.toString)
      .set("spark.ui.enabled", "false")
      .set("spark.sql.shuffle.partitions", "2")
      .set(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key, "false")
      .set(SQLConf.WINDOW_TOP_ONE_TO_AGGREGATE_ENABLED.key, "true")
    val spark = SparkSession.builder().config(conf).getOrCreate()
    try {
      f(spark)
    } finally {
      spark.stop()
      SparkContext.getActive.foreach(_.stop())
    }
  }

  private def query(rows: Long, keys: Int, payload: String): String =
    s"""select k, v, length(s) as len from (
       |  select k, v, s, row_number() over (partition by k order by v desc) as rn from (
       |    select id % $keys as k, id as v, $payload as s from range($rows)))
       |where rn = 1""".stripMargin

  private def result(spark: SparkSession, q: String): Set[(Long, Long, Int)] =
    spark.sql(q).collect().map(r => (r.getLong(0), r.getLong(1), r.getInt(2))).toSet

  private def noCodegen(spark: SparkSession): Unit = {
    spark.conf.set(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key, "false")
    spark.conf.set(SQLConf.CODEGEN_FACTORY_MODE.key, "NO_CODEGEN")
  }

  // Input in improving order: every row replaces the buffer of its group by a longer one, so the
  // map holds a dead record per row; with a tiny memory it spills again and again, a key having
  // a run in every spill.
  for ((name, fallback) <- Seq("codegen" -> false, "no codegen" -> true)) {
    test(s"several spills with dead records ($name)") {
      withSession(24L << 20) { spark =>
        if (fallback) noCodegen(spark)
        val q = query(300000L, 400, "repeat('x', cast(10 + id / 1000 as int))")
        val expected = spark.conf.get(SQLConf.WINDOW_TOP_ONE_TO_AGGREGATE_ENABLED.key)
        assert(expected == "true")
        val got = result(spark, q)
        spark.conf.set(SQLConf.WINDOW_TOP_ONE_TO_AGGREGATE_ENABLED.key, "false")
        assert(got == result(spark, q))
        assert(got.size == 400)
      }
    }
  }

  // The new buffer of a group (new or existing) does not fit in the memory of an empty map.
  for ((name, fallback) <- Seq("codegen" -> false, "no codegen" -> true)) {
    test(s"a buffer that the map cannot hold fails the task ($name)") {
      withSession(10L << 20) { spark =>
        if (fallback) noCodegen(spark)
        val q =
          """select k, v, s from (
            |  select k, v, s, row_number() over (partition by k order by v desc) as rn from (
            |    select id % 2 as k, id as v, repeat('x', cast(8000000 + id as int)) as s
            |    from range(4))) where rn = 1""".stripMargin
        val pool = Executors.newSingleThreadExecutor { r =>
          val t = new Thread(r, "topone-oom-query")
          t.setDaemon(true)
          t
        }
        val future = pool.submit(new Callable[Unit] {
          override def call(): Unit = spark.sql(q).collect()
        })
        val error = try {
          intercept[java.util.concurrent.ExecutionException](future.get(60, TimeUnit.SECONDS))
        } catch {
          case _: TimeoutException =>
            fail("the query does not end: it retries to store the buffer for ever")
        }
        val cause = error.getCause
        assert(cause.isInstanceOf[SparkException], cause)
        assert(cause.getMessage.contains("UNABLE_TO_ACQUIRE_MEMORY") ||
          cause.getMessage.toLowerCase.contains("memory"), cause.getMessage)
        pool.shutdownNow()
      }
    }
  }

  // The keys exist with small buffers, then rows with buffers that do not fit replace them.
  for ((name, fallback) <- Seq("codegen" -> false, "no codegen" -> true)) {
    test(s"the buffer of an existing key grows beyond the memory ($name)") {
      withSession(10L << 20) { spark =>
        if (fallback) noCodegen(spark)
        val q =
          """select k, v, s from (
            |  select k, v, s, row_number() over (partition by k order by v desc) as rn from (
            |    select id % 2 as k, id as v,
            |      repeat('x', if(id < 4, 10, cast(8000000 + id as int))) as s
            |    from range(8))) where rn = 1""".stripMargin
        val pool = Executors.newSingleThreadExecutor { r =>
          val t = new Thread(r, "topone-oom-existing")
          t.setDaemon(true)
          t
        }
        val future = pool.submit(new Callable[Unit] {
          override def call(): Unit = spark.sql(q).collect()
        })
        val error = try {
          intercept[java.util.concurrent.ExecutionException](future.get(60, TimeUnit.SECONDS))
        } catch {
          case _: TimeoutException => fail("the query does not end")
        }
        assert(error.getCause.isInstanceOf[SparkException], error.getCause)
        pool.shutdownNow()
      }
    }
  }
}
