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

import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Partial, TopOne}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Window => LogicalWindow}
import org.apache.spark.sql.execution.aggregate.{BaseAggregateExec, HashAggregateExec, ObjectHashAggregateExec, SortAggregateExec}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class TopOneAggregateSuite extends QueryTest with SharedSparkSession
  with AdaptiveSparkPlanHelper {
  import testImplicits._

  private val topOneConf = SQLConf.WINDOW_TOP_ONE_TO_AGGREGATE_ENABLED.key

  private def hasTopOne(df: DataFrame): Boolean = {
    df.queryExecution.optimizedPlan.exists {
      case a: Aggregate => a.aggregateExpressions.exists(_.exists(_.isInstanceOf[TopOne]))
      case _ => false
    }
  }

  /** Runs the query with and without the rewrite; the ties are avoided by the caller. */
  private def checkRewrite(query: String, otherModes: Boolean = true): Unit = {
    val expected = withSQLConf(topOneConf -> "false") {
      val df = sql(query)
      assert(df.queryExecution.optimizedPlan.exists(_.isInstanceOf[LogicalWindow]) ||
        df.queryExecution.optimizedPlan.exists(_.getClass.getSimpleName == "WindowGroupLimit"))
      df.collect().toSeq
    }
    withSQLConf(topOneConf -> "true") {
      val df = sql(query)
      assert(hasTopOne(df), df.queryExecution.optimizedPlan.toString)
      assert(!df.queryExecution.optimizedPlan.exists(_.isInstanceOf[LogicalWindow]))
      checkAnswer(df, expected)
      // The aggregation is a hash aggregation at both stages, whatever the payload.
      val plan = df.queryExecution.executedPlan
      val aggregates = collect(plan) { case a: BaseAggregateExec => a }
      assert(aggregates.size == 2 && aggregates.forall(_.isInstanceOf[HashAggregateExec]),
        plan.toString)
      assert(collect(plan) { case _: SortAggregateExec | _: ObjectHashAggregateExec => 1 }.isEmpty)
    }
    // Other execution modes of the aggregation: no codegen, the sort-based fallback, the
    // pass-through of the adaptive partial aggregation and a tiny task memory.
    (if (otherModes) Seq(
      Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"),
      Seq(SQLConf.CODEGEN_FACTORY_MODE.key -> "NO_CODEGEN"),
      Seq("spark.sql.TungstenAggregate.testFallbackStartsAt" -> "0,10"),
      Seq("spark.sql.TungstenAggregate.testFallbackStartsAt" -> "0,10",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"),
      Seq(SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_MIN_ROWS.key -> "50",
        SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_MIN_COMPACTION.key -> "100000"),
      Seq(SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_MIN_ROWS.key -> "50",
        SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_MIN_COMPACTION.key -> "100000",
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"),
      Seq(SQLConf.SHUFFLE_PARTITIONS.key -> "1", SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false")
    ) else Seq.empty[Seq[(String, String)]]).foreach { confs =>
      withSQLConf((topOneConf -> "true") +: confs: _*) {
        withClue(confs.toString) { checkAnswer(sql(query), expected) }
      }
    }
  }

  private def data(): Unit = {
    val rows = (0 until 2000).map { i =>
      val k = if (i % 17 == 0) null else (i % 23).toString
      val k2 = i % 3
      // unique (k, k2, ts) so no ties
      val ts = if (i % 11 == 0) null else Integer.valueOf((i * 7919) % 10007)
      val d = if (i % 13 == 0) Double.NaN else if (i % 29 == 0) -0.0 else i.toDouble / 3
      (k, k2, ts, d, s"payload-$i" * (1 + i % 5), BigDecimal(i) / 7, (i, s"s$i"), i)
    }
    rows.toDF("k", "k2", "ts", "d", "s", "dec", "st", "id").createOrReplaceTempView("t")
  }

  test("top one matches row_number() = 1") {
    data()
    Seq("ts DESC", "ts ASC", "ts DESC NULLS LAST", "ts ASC NULLS FIRST").foreach { o =>
      checkRewrite(
        s"""SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY k ORDER BY $o, id) rn
           |FROM t) WHERE rn = 1""".stripMargin)
    }
  }

  test("mixed directions, several keys, several partition keys") {
    data()
    checkRewrite(
      """SELECT k, k2, s, dec, st FROM (SELECT *, row_number() OVER (
        |PARTITION BY k, k2 ORDER BY ts DESC NULLS LAST, id ASC) rn FROM t) WHERE rn <= 1""".stripMargin)
    checkRewrite(
      """SELECT * FROM (SELECT *, row_number() OVER (
        |PARTITION BY k2 ORDER BY ts ASC NULLS LAST, id DESC) rn FROM t) WHERE 2 > rn""".stripMargin)
  }

  test("floating point order and partition keys") {
    data()
    checkRewrite(
      """SELECT * FROM (SELECT *, row_number() OVER (
        |PARTITION BY d ORDER BY id DESC) rn FROM t) WHERE rn = 1""".stripMargin)
    checkRewrite(
      """SELECT * FROM (SELECT *, row_number() OVER (
        |PARTITION BY k2 ORDER BY d DESC, id) rn FROM t) WHERE rn < 2""".stripMargin)
  }

  test("remaining predicates are kept, other shapes are not rewritten") {
    data()
    checkRewrite(
      """SELECT * FROM (SELECT *, row_number() OVER (
        |PARTITION BY k ORDER BY id) rn FROM t) WHERE rn = 1 AND k2 > 0""".stripMargin)
    withSQLConf(topOneConf -> "true") {
      Seq(
        "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY k ORDER BY id) rn FROM t) " +
          "WHERE rn = 2",
        "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY k ORDER BY id) rn FROM t) " +
          "WHERE rn <= 2",
        "SELECT * FROM (SELECT *, rank() OVER (PARTITION BY k ORDER BY id) rn FROM t) " +
          "WHERE rn = 1",
        "SELECT * FROM (SELECT *, row_number() OVER (ORDER BY id) rn FROM t) WHERE rn = 1",
        "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY k ORDER BY id) rn, " +
          "sum(id) OVER (PARTITION BY k ORDER BY id) sm FROM t) WHERE rn = 1",
        "SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY k ORDER BY id) rn FROM t) " +
          "WHERE rn = 1 OR k2 = 1"
      ).foreach { q =>
        assert(!hasTopOne(sql(q)), q)
      }
    }
    withSQLConf(topOneConf -> "false") {
      assert(!hasTopOne(sql("SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY k " +
        "ORDER BY id) rn FROM t) WHERE rn = 1")))
    }
  }

  test("DataFrame API form and projection above the filter") {
    data()
    import org.apache.spark.sql.expressions.Window
    import org.apache.spark.sql.functions._
    val w = Window.partitionBy($"k2").orderBy($"ts".desc_nulls_last, $"id")
    val df = spark.table("t").withColumn("rn", row_number().over(w)).where($"rn" === 1)
      .select($"k2", $"s", $"id")
    val expected = withSQLConf(topOneConf -> "false") { df.collect().toSeq }
    withSQLConf(topOneConf -> "true") {
      val again = spark.table("t").withColumn("rn", row_number().over(w)).where($"rn" === 1)
        .select($"k2", $"s", $"id")
      assert(hasTopOne(again))
      checkAnswer(again, expected)
    }
  }

  test("many groups grow the hash map while buffers are replaced") {
    // 60000 groups: the map of the first stage grows several times (the entry of the group that
    // triggered the growth is replaced right after it was inserted).
    spark.range(300000).selectExpr(
      "pmod(xxhash64(id), 60000) as k", "xxhash64(id) as v", "concat('payload-', id) as s",
      "id as id").createOrReplaceTempView("many")
    checkRewrite(
      """SELECT * FROM (SELECT *, row_number() OVER (PARTITION BY k ORDER BY v DESC) rn
        |FROM many) WHERE rn = 1""".stripMargin, otherModes = false)
  }

  test("collated partition keys") {
    val rows = Seq("a", "A", "b", "B", "a", "c").zipWithIndex.map { case (s, i) => (s, i) }
    rows.toDF("c", "id").createOrReplaceTempView("coll")
    val q = """SELECT c, id FROM (SELECT c COLLATE UTF8_LCASE c, id, row_number() OVER (
        |PARTITION BY c COLLATE UTF8_LCASE ORDER BY id DESC) rn FROM coll) WHERE rn = 1"""
      .stripMargin
    withSQLConf(topOneConf -> "true") {
      val df = sql(q)
      assert(hasTopOne(df))
      checkAnswer(df.selectExpr("id"), Seq(Row(3), Row(4), Row(5)))
    }
  }

  /** Pass-through rows of the partial hash aggregate, None when it is not adaptive. */
  private def passthroughRows(df: DataFrame): Option[Long] = {
    df.collect()
    val partial = collect(df.queryExecution.executedPlan) {
      case h: HashAggregateExec if h.aggregateExpressions.exists(_.mode == Partial) => h
    }
    assert(partial.size == 1, df.queryExecution.executedPlan.toString)
    partial.head.metrics.get("numPassthroughRows").map(_.value)
  }

  test("the TopOne partial aggregation is adaptive on its own; other aggregates are unchanged") {
    val globalConf = SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key
    val minRows = SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_MIN_ROWS.key
    val topOneAdaptive = SQLConf.TOP_ONE_ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key
    // unique keys: nothing to compact, the partial aggregation must be bypassed
    val topOne = "select k, v from (select id as k, id * 3 as v, " +
      "row_number() over (partition by id order by id * 3 desc) rn from " +
      "(select /*+ REPARTITION(4) */ * from range(20000))) where rn = 1"
    val plain = "select id as k, max(id * 3) as v from " +
      "(select /*+ REPARTITION(4) */ * from range(20000)) group by id"
    withSQLConf(minRows -> "1000", "spark.sql.shuffle.partitions" -> "2",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      // only the rewrite conf is on, the global adaptive conf keeps its default (off)
      withSQLConf(topOneConf -> "true") {
        assert(!spark.conf.get(SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED))
        val df = sql(topOne)
        assert(hasTopOne(df))
        assert(passthroughRows(df).exists(_ > 0))
        assert(df.count() == 20000)
      }
      withSQLConf(topOneConf -> "true", topOneAdaptive -> "false") {
        assert(passthroughRows(sql(topOne)).isEmpty)
      }
      // a plain aggregate follows the global conf only
      withSQLConf(topOneConf -> "true") {
        assert(passthroughRows(sql(plain)).isEmpty)
        withSQLConf(topOneAdaptive -> "false") {
          assert(passthroughRows(sql(plain)).isEmpty)
        }
      }
      withSQLConf(globalConf -> "true") {
        assert(passthroughRows(sql(plain)).exists(_ > 0))
        // the TopOne switch does not turn a plain aggregate adaptive off
        withSQLConf(topOneAdaptive -> "false") {
          assert(passthroughRows(sql(plain)).exists(_ > 0))
        }
      }
    }
  }

  test("a hash aggregation shuffles the best row only, other operators keep the empty flag") {
    val q = "select k, v, s from (select id % 50 as k, id * 7 % 1000 as v, cast(id as string) s, " +
      "row_number() over (partition by id % 50 order by id * 7 % 1000 desc, id) rn " +
      "from range(5000)) where rn = 1"
    val expected = withSQLConf(topOneConf -> "false") { sql(q).collect().toSeq }
    withSQLConf(topOneConf -> "true", SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      val df = sql(q)
      checkAnswer(df, expected)
      val tops = collect(df.queryExecution.executedPlan) {
        case a: BaseAggregateExec => a.aggregateExpressions.map(_.aggregateFunction)
      }.flatten.collect { case t: TopOne => t }
      assert(tops.size == 2 && tops.forall(!_.supportsEmptyBuffer))
      // the buffer is the values: (k, v, s) without the group key k
      assert(tops.forall(_.aggBufferAttributes.size == tops.head.values.size))
      // the empty buffer of a new group holds nulls, whatever the nullability of the values
      assert(tops.forall(_.aggBufferAttributes.forall(_.nullable)))
      assert(tops.exists(_.values.exists(!_.nullable)))
    }
    // a sort aggregate, planned or replacing a hash aggregate, runs the function with the flag
    val sorted = "select k, v, s from (select k, v, s, row_number() over " +
      "(partition by k order by v desc, s) rn from (select id % 50 as k, id * 7 % 1000 as v, " +
      "cast(id as string) s from range(5000) order by k)) where rn = 1"
    val expectedSorted = withSQLConf(topOneConf -> "false") { sql(sorted).collect().toSeq }
    Seq(
      (sorted, SQLConf.REPLACE_HASH_WITH_SORT_AGG_ENABLED.key -> "true", expectedSorted)
    ).foreach { case (query, (key, value), answer) =>
      withSQLConf(topOneConf -> "true", key -> value,
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
        val df = sql(query)
        checkAnswer(df, answer)
        val plan = df.queryExecution.executedPlan
        val sortAggs = collect(plan) { case a: SortAggregateExec => a }
        assert(sortAggs.nonEmpty || key == SQLConf.REPLACE_HASH_WITH_SORT_AGG_ENABLED.key)
        assert(sortAggs.flatMap(_.aggregateExpressions).map(_.aggregateFunction).forall {
          case t: TopOne => t.supportsEmptyBuffer
          case _ => true
        })
      }
    }
  }

  test("the partial output is sorted by key, with a fixed-length key unless rows were bypassed") {
    val q = "select k, v, s from (select id % 1000 as k, id as v, cast(id as string) s, " +
      "row_number() over (partition by id % 1000 order by id desc) rn " +
      "from (select /*+ REPARTITION(3) */ * from range(9000))) where rn = 1"
    def partialKeys(bypass: Boolean): Seq[Seq[Long]] = {
      val minRows = SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_MIN_ROWS.key
      withSQLConf(topOneConf -> "true", SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        minRows -> (if (bypass) "100" else "100000"),
        SQLConf.TOP_ONE_ADAPTIVE_MIN_COMPACTION.key -> (if (bypass) "1000" else "1.02")) {
        val df = sql(q)
        val stage = collect(df.queryExecution.executedPlan) {
          case w @ WholeStageCodegenExec(a: HashAggregateExec)
              if a.aggregateExpressions.head.mode == Partial => w
        }.head
        stage.execute().mapPartitions(it => Iterator(it.map(_.getLong(0)).toSeq)).collect().toSeq
      }
    }
    val sortedParts = partialKeys(bypass = false)
    assert(sortedParts.forall(keys => keys == keys.sorted) && sortedParts.forall(_.nonEmpty),
      sortedParts.map(_.take(12).mkString(",")).mkString(" | "))
    assert(partialKeys(bypass = true).exists(keys => keys != keys.sorted))
  }

  private val rnQuery = "select k, v, s, rn from (select id % 7 as k, id as v, " +
    "cast(id as string) as s, row_number() over (partition by id % 7 order by id desc) rn " +
    "from range(100)) where rn = 1"

  test("the rewrite keeps the output attributes of the window plan") {
    val (window, aggregate) = withSQLConf(topOneConf -> "true") {
      val df = sql(rnQuery)
      assert(hasTopOne(df))
      (df.queryExecution.analyzed.output, df.queryExecution.optimizedPlan.output)
    }
    assert(window.size == aggregate.size)
    window.zip(aggregate).foreach { case (w, a) =>
      assert(w.exprId == a.exprId && w.name == a.name && w.nullable == a.nullable &&
        w.metadata == a.metadata && w.dataType == a.dataType, s"$w vs $a")
    }
    // metadata of a column is kept
    val withMetadata = spark.range(100).selectExpr("id % 7 as k", "id as v")
      .withColumn("m", org.apache.spark.sql.functions.col("v").as("m",
        new org.apache.spark.sql.types.MetadataBuilder().putString("doc", "x").build()))
    withSQLConf(topOneConf -> "true") {
      val w = org.apache.spark.sql.expressions.Window.partitionBy("k")
        .orderBy(org.apache.spark.sql.functions.col("v").desc)
      val df = withMetadata.withColumn("rn", org.apache.spark.sql.functions.row_number().over(w))
        .where("rn = 1")
      assert(hasTopOne(df))
      assert(df.schema("m").metadata.getString("doc") == "x")
    }
  }

  test("no rewrite without hash aggregation or for streaming plans") {
    withSQLConf(topOneConf -> "true", SQLConf.USE_HASH_AGG.key -> "false") {
      assert(!hasTopOne(sql(rnQuery)))
    }
    withSQLConf(topOneConf -> "true") {
      val stream = org.apache.spark.sql.execution.streaming.runtime.MemoryStream[(Int, Int)]
      import org.apache.spark.sql.expressions.Window
      val w = Window.partitionBy("_1").orderBy("_2")
      val df = stream.toDF().withColumn("rn", org.apache.spark.sql.functions.row_number().over(w))
        .where("rn = 1")
      val analyzed = df.queryExecution.analyzed
      assert(analyzed.isStreaming)
      assert(org.apache.spark.sql.catalyst.optimizer.RewriteWindowTopOneToAggregate(analyzed)
        .fastEquals(analyzed))
    }
  }

  test("two TopOne aggregates over the same input are not merged into a sort aggregate") {
    withSQLConf(topOneConf -> "true", SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
      withTempPath { dir =>
      spark.range(1000).selectExpr("id % 10 as k", "id as v").write.parquet(dir.getCanonicalPath)
      spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("t_p7")
      def one(dir: String): String =
        s"(select sum(v) from (select v, row_number() over (partition by k order by v $dir) rn " +
        "from t_p7) where rn = 1)"
      val df = sql(s"select ${one("desc")} as a, ${one("asc")} as b")
      checkAnswer(df, Row(9945L, 45L))
      // no aggregate holds two TopOne functions: it would not be a hash aggregate
      val counts = df.queryExecution.optimizedPlan.collectWithSubqueries {
        case a: Aggregate => a.aggregateExpressions.flatMap(_.collect { case t: TopOne => t }).size
      }
      assert(counts.nonEmpty && counts.forall(_ <= 1), counts.toString)
      val plan = df.queryExecution.executedPlan
      val aggs = collect(plan) { case a: BaseAggregateExec => a } ++
        plan.subqueriesAll.flatMap(p => collect(p) { case a: BaseAggregateExec => a })
      assert(aggs.exists(_.isInstanceOf[HashAggregateExec]))
      assert(!aggs.exists(a => a.isInstanceOf[SortAggregateExec] &&
        a.aggregateExpressions.exists(_.aggregateFunction.isInstanceOf[TopOne])), plan.toString)
      }
    }
  }
}
