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

import org.apache.spark.sql.{DataFrame, QueryTest}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Partial, TopOne}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Window => LogicalWindow}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.aggregate.HashAggregateExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/** Edge cases of the `row_number() = 1` rewrite: types, ties, adaptive modes, query shapes. */
class TopOneAggregateEdgeSuite extends QueryTest with SharedSparkSession
  with AdaptiveSparkPlanHelper {

  private val topOneConf = SQLConf.WINDOW_TOP_ONE_TO_AGGREGATE_ENABLED.key

  private def hasTopOne(df: DataFrame): Boolean = df.queryExecution.optimizedPlan.exists {
    case a: Aggregate => a.aggregateExpressions.exists(_.exists(_.isInstanceOf[TopOne]))
    case _ => false
  }

  /** Rows as strings, so that -0.0, 0.0 and NaN are told apart and arrays compare by value. */
  private def strings(df: DataFrame): Set[String] = df.collect().map { r =>
    r.toSeq.map {
      case b: Array[Byte] => java.util.Arrays.toString(b)
      case other => String.valueOf(other)
    }.mkString("[", ",", "]")
  }.toSet

  private val noCodegen = Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
    SQLConf.CODEGEN_FACTORY_MODE.key -> "NO_CODEGEN")

  /** The rewrite gives the rows of the window plan, in codegen and interpreted mode. */
  private def same(query: String, rewritten: Boolean = true): Unit = {
    val expected = withSQLConf(topOneConf -> "false") { strings(sql(query)) }
    assert(expected.nonEmpty)
    Seq(Seq.empty[(String, String)], noCodegen).foreach { confs =>
      withSQLConf((topOneConf -> "true") +: confs: _*) {
        val df = sql(query)
        assert(hasTopOne(df) == rewritten, df.queryExecution.optimizedPlan.toString)
        assert(strings(df) == expected, confs.toString)
      }
    }
  }

  // T1: the adaptive pass-through of the TopOne confs, with half of the keys repeating.
  private val halfRepeating = "select k, v, s from (select k, v, s, row_number() over " +
    "(partition by k order by v desc, id) rn from (select id, " +
    "if(id % 2 = 0, id % 500, id + 1000000) as k, (id * 7919) % 100003 as v, " +
    "cast(id as string) as s from range(20000))) where rn = 1"

  for ((name, confs) <- Seq("codegen" -> Seq.empty[(String, String)], "no codegen" -> noCodegen)) {
    test(s"adaptive pass-through with the TopOne confs ($name)") {
      val expected = withSQLConf(topOneConf -> "false") { strings(sql(halfRepeating)) }
      withSQLConf((Seq(topOneConf -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_MIN_ROWS.key -> "200",
        SQLConf.TOP_ONE_ADAPTIVE_MIN_COMPACTION.key -> "100000") ++ confs): _*) {
        val df = sql(halfRepeating)
        assert(hasTopOne(df))
        assert(strings(df) == expected)
        val partial = collect(df.queryExecution.executedPlan) {
          case h: HashAggregateExec if h.aggregateExpressions.exists(_.mode == Partial) => h
        }
        assert(partial.size == 1)
        assert(partial.head.metrics("numPassthroughRows").value > 0)
      }
    }
  }

  // T2: types
  test("double partition key keeps the raw bits of the returned row") {
    val q = "select d, id from (select d, id, row_number() over (partition by d order by id) " +
      "rn from (select id, case id % 4 when 0 then -0.0d when 1 then 0.0d when 2 then " +
      "cast('NaN' as double) else 1.5d end as d from range(40))) where rn = 1"
    same(q)
    val got = withSQLConf(topOneConf -> "true") { sql(q).collect() }
    // the first row of the group {0.0, -0.0} is id 0, whose value is -0.0
    val bits = got.map(r => r.getLong(1) -> java.lang.Double.doubleToRawLongBits(r.getDouble(0)))
    assert(bits.contains(0L -> java.lang.Double.doubleToRawLongBits(-0.0d)))
    assert(got.length == 3)
  }

  test("collated key returns the spelling of a real row") {
    val q = "select c, id from (select c, id, row_number() over (partition by c order by id " +
      "desc) rn from (select id, concat(case id % 3 when 0 then 'a' when 1 then 'A' else " +
      "'b' end, '') collate utf8_lcase as c from range(30))) where rn = 1"
    same(q)
    withSQLConf(topOneConf -> "true") {
      val df = sql(q)
      assert(hasTopOne(df))
      df.collect().foreach { r =>
        val id = r.getLong(1)
        assert(r.getString(0) == (if (id % 3 == 0) "a" else if (id % 3 == 1) "A" else "b"))
      }
    }
  }

  test("struct of a double and an array of collated strings as partition key") {
    val q = "select d, a, id from (select d, a, id, row_number() over (partition by " +
      "struct(d, a) order by id) rn from (select id, if(id % 2 = 0, -0.0d, 0.0d) as d, " +
      "array(concat('x', cast(id % 3 as string)) collate utf8_lcase) as a from " +
      "range(60))) where rn = 1"
    same(q)
  }

  test("payload types") {
    val q = "select * from (select *, row_number() over (partition by k order by id desc) rn " +
      "from (select id, id % 6 as k, array(id, id + 1) as arr, cast(concat('b', id) as binary) " +
      "as bin, cast('2020-01-01 00:00:00' as timestamp_ntz) + make_dt_interval(0, 0, 0, id) " +
      "as ntz, make_dt_interval(id) as dti, make_ym_interval(id) as ymi, " +
      "cast(id as decimal(38, 10)) / 3 as dec, cast(id as char(5)) as ch, " +
      "cast(id as varchar(5)) as vc, if(id % 2 = 0, null, repeat('z', 100)) as nvl, " +
      "if(id % 3 = 0, '', 'e') as emp, if(id > 50, repeat('x', 2000000), '') as big " +
      "from range(60))) where rn = 1"
    same(q)
  }

  test("types that cannot be ordered block the rewrite") {
    Seq("map(id, id)", "parse_json(cast(id as string))", "make_interval(0, 0, 0, id)")
      .foreach { e =>
        val q = s"select * from (select *, row_number() over (partition by k order by id) rn " +
          s"from (select id, id % 5 as k, $e as c from range(50))) where rn = 1"
        withSQLConf(topOneConf -> "true") {
          val df = sql(q)
          assert(!hasTopOne(df), e)
          assert(df.queryExecution.optimizedPlan.exists(_.isInstanceOf[LogicalWindow]) ||
            df.queryExecution.optimizedPlan.exists(_.nodeName == "WindowGroupLimit"), e)
        }
      }
  }

  // T3: atomicity
  test("every output row is one complete input row, with ties") {
    val input = "select id, id % 40 as k, id % 3 as v, concat('s', id) as s, id * 1.5d as d, " +
      "array(id, id * 2) as arr from range(5000)"
    val q = s"select * from (select *, row_number() over (partition by k order by v desc) " +
      s"rn from ($input)) where rn = 1"
    Seq(Seq.empty[(String, String)], noCodegen,
      Seq("spark.sql.TungstenAggregate.testFallbackStartsAt" -> "0,10")).foreach { confs =>
      withSQLConf((topOneConf -> "true") +: confs: _*) {
        val df = sql(q).drop("rn")
        assert(hasTopOne(sql(q)))
        val out = df.collect()
        assert(out.length == 40)
        val byId = spark.sql(input).collect().map(r => r.getLong(0) -> r).toMap
        out.foreach { r =>
          val in = byId(r.getLong(0))
          assert(r == in, s"$r is not the input row $in")
        }
        // the best value of a key is picked, whichever row of the ties
        assert(out.forall(r => r.getLong(2) == 2L))
      }
    }
  }

  // T5: shapes
  private def sub(where: String = "rn = 1", select: String = "*", order: String = "id desc") =
    s"select $select from (select *, row_number() over (partition by k order by $order) rn " +
      s"from (select id, id % 9 as k, id % 5 as a, id % 7 as b, cast(id as string) as s " +
      s"from range(500))) where $where"

  test("rn used above the filter") {
    same(sub(select = "id, k, rn + 1 as r"))
    same(s"select x.id, y.k from (${sub()}) x join (${sub(order = "id")}) y on x.rn = y.rn " +
      "and x.k = y.k")
    same(s"select id, k, rn, row_number() over (order by id) as o from (${sub()})")
    same(s"select k, count(*) from (${sub()}) where rn = 1 group by k")
  }

  test("other predicates on rn") {
    same(sub(where = "rn = 1 and rn <= 5"))
    same(sub(where = "rn = 1 and id > 100"))
    same(sub(where = "rn < 2"))
    same(sub(where = "rn = 1L"))
    same(sub(where = "rn = 2"), rewritten = false)
    same(sub(where = "rn <= 2 and rn >= 1"), rewritten = false)
  }

  test("order keys and partition keys that are expressions") {
    same(sub(order = "a + b desc, id"))
    same("select id, k from (select id, k, row_number() over (partition by k + 1 order by " +
      "id) rn from (select id, id % 9 as k from range(300))) where rn = 1")
    same("select id from (select id, row_number() over (partition by id % 4, id % 3 order by " +
      "id desc) rn from range(300)) where rn = 1")
  }

  test("cached DataFrame, CTE used twice, AQE on and off") {
    Seq("true", "false").foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
        same(s"with t as (${sub()}) select a.id, b.k from t a join t b on a.k = b.k")
        same(sub())
      }
    }
    val q = sub()
    val expected = withSQLConf(topOneConf -> "false") { strings(sql(q)) }
    withSQLConf(topOneConf -> "true") {
      val cached = sql(q).cache()
      try {
        assert(strings(cached) == expected)
        assert(strings(sql(q)) == expected)
      } finally {
        cached.unpersist()
      }
    }
  }

  test("the conf off, and plain aggregates, keep their plans") {
    val window = sub()
    withSQLConf(topOneConf -> "false") {
      val df = sql(window)
      assert(!hasTopOne(df))
      assert(df.queryExecution.optimizedPlan.exists(_.isInstanceOf[LogicalWindow]) ||
        df.queryExecution.optimizedPlan.exists(_.nodeName == "WindowGroupLimit"))
    }
    Seq("select k, max(id), count(*) from (select id, id % 9 as k from range(100)) group by k",
      "select k, first(id) from (select id, id % 9 as k from range(100)) group by k",
      "select id, row_number() over (partition by id % 3 order by id) from range(50)")
      .foreach { q =>
        val off = withSQLConf(topOneConf -> "false") { sql(q).queryExecution.optimizedPlan }
        val on = withSQLConf(topOneConf -> "true") { sql(q).queryExecution.optimizedPlan }
        assert(off.treeString(verbose = false).replaceAll("#\\d+L?", "#") ==
          on.treeString(verbose = false).replaceAll("#\\d+L?", "#"), q)
      }
  }


  // A3/M1: wide payloads, the replace path of the generated code
  for (cols <- Seq(90, 150, 300)) {
    test(s"wide payload of $cols columns") {
      val columns = (0 until cols).map { i =>
        if (i % 3 == 0) s"cast(id + $i as string) as c$i" else s"id * $i as c$i"
      }.mkString(", ")
      val q = s"select * from (select *, row_number() over (partition by k order by id desc) " +
        s"rn from (select id % 11 as k, id, $columns from range(400))) where rn = 1"
      val expected = withSQLConf(topOneConf -> "false") { strings(sql(q)) }
      Seq(
        Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
          SQLConf.WHOLESTAGE_MAX_NUM_FIELDS.key -> "1000"),
        Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true",
          SQLConf.WHOLESTAGE_MAX_NUM_FIELDS.key -> "1000",
          SQLConf.CODEGEN_METHOD_SPLIT_THRESHOLD.key -> "100"),
        Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true"),
        Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"),
        Seq(SQLConf.CODEGEN_FACTORY_MODE.key -> "NO_CODEGEN")).foreach { confs =>
        withSQLConf((topOneConf -> "true") +: confs: _*) {
          withClue(confs.toString) {
            val df = sql(q)
            assert(hasTopOne(df))
            assert(strings(df) == expected)
            // a wide buffer is not compiled into one big method: it is slower than the sort
            val aggregates = collect(df.queryExecution.executedPlan) {
              case h: HashAggregateExec => h
            }
            assert(aggregates.nonEmpty)
            assert(aggregates.forall(_.supportCodegen == (cols <= 100)), cols.toString)
          }
        }
      }
    }
  }
}
