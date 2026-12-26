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

package org.apache.spark.sql

import org.apache.spark.SparkArithmeticException
import org.apache.spark.sql.catalyst.expressions.aggregate.{Count, Partial}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.aggregate.{HashAggregateExec, PartialCount, SumWithMultiplicity}
import org.apache.spark.sql.execution.joins.{BaseJoinExec, BroadcastHashJoinExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class PushPartialAggregationThroughJoinSuite
    extends QueryTest with SharedSparkSession with AdaptiveSparkPlanHelper {
  private val reductionRatio = SQLConf.PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN_MAX_REDUCTION_RATIO.key

  private def countedInputs(df: DataFrame): Seq[PartialCount] =
    df.queryExecution.optimizedPlan.collectWithSubqueries { case p: PartialCount => p }

  test("counted join input reduces fanout and preserves decimal SUM, COUNT and filters") {
    withTempView("fact", "dim") {
      spark.range(0, 512, 1, 2).selectExpr(
        "id % 4 AS zip", "if(id % 2 = 0, 'US', 'CA') AS country",
        "if(id % 5 = 0, null, cast(id % 9 - 4 as decimal(7, 2))) AS net_paid")
        .createOrReplaceTempView("fact")
      spark.range(0, 128, 1, 2).selectExpr(
        "id % 4 AS zip", "if(id % 2 = 0, 'us', 'ca') AS country", "id % 3 AS state")
        .createOrReplaceTempView("dim")

      val query = """
        |SELECT d.state, SUM(f.net_paid), COUNT(*), COUNT(f.net_paid),
        |  SUM(f.net_paid) FILTER (WHERE d.state <> 0)
        |FROM fact f JOIN dim d ON f.zip = d.zip AND f.country = upper(d.country)
        |GROUP BY d.state
        |""".stripMargin

      for (aqe <- Seq(false, true); ansi <- Seq(false, true)) {
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
          SQLConf.ANSI_ENABLED.key -> ansi.toString,
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> (if (aqe) "4k" else "-1"),
          SQLConf.SHUFFLE_PARTITIONS.key -> "2",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> aqe.toString,
          SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key -> "true") {
          val baseline = withSQLConf(reductionRatio -> "0.0") {
            val df = sql(query)
            assert(countedInputs(df).isEmpty)
            val rows = df.collect().toSeq
            (rows, joinOutputRows(df))
          }
          withSQLConf(reductionRatio -> "1.0") {
            val df = sql(query)
            assert(countedInputs(df).size == 1)
            assert(countedInputs(df).head.child.output.exists(_.name == "state"))
            checkAnswer(df, baseline._1)
            assert(joinOutputRows(df) < baseline._2 / 4)
            if (aqe) {
              assert(exists(df.queryExecution.executedPlan)(_.isInstanceOf[BroadcastHashJoinExec]))
            }
            assert(exists(df.queryExecution.executedPlan) {
              case a: HashAggregateExec => a.aggregateExpressions.exists { ae =>
                ae.mode == Partial && ae.aggregateFunction.isInstanceOf[Count]
              } && a.output.exists(_.name == "multiplicity")
              case _ => false
            })
          }
        }
      }
    }
  }

  private def joinOutputRows(df: DataFrame): Long =
    collect(df.queryExecution.executedPlan) {
      case j: BaseJoinExec => j.longMetric("numOutputRows").value
    }.sum

  test("null-safe equality, null arguments and an empty join preserve aggregate results") {
    withTempView("l", "r") {
      sql("SELECT * FROM VALUES (null, 5L), (1, null), (2, 2L), (2, 3L) AS t(k, v)")
        .createOrReplaceTempView("l")
      sql("SELECT * FROM VALUES (null), (null), (1), (1), (3) AS t(k)")
        .createOrReplaceTempView("r")
      withSQLConf(
        reductionRatio -> "1.0",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
        val grouped = sql("SELECT l.k, SUM(l.v), COUNT(l.v), COUNT(*) FROM l JOIN r " +
          "ON l.k <=> r.k GROUP BY l.k")
        assert(countedInputs(grouped).size == 1)
        checkAnswer(grouped, Seq(Row(null, 10L, 2L, 2L), Row(1, null, 0L, 2L)))

        val empty = sql("SELECT SUM(l.v), COUNT(*) FROM l JOIN r ON l.k = r.k + 10")
        checkAnswer(empty, Row(null, 0L))

        val scalar = sql("SELECT (SELECT SUM(l.v) FROM l JOIN r ON l.k <=> r.k)")
        assert(countedInputs(scalar).size == 1)
        checkAnswer(scalar, Row(10L))
      }
    }
  }

  test("adaptive partial count passes through unreduced rows with multiplicity one") {
    withSQLConf(
      reductionRatio -> "1.0",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_MIN_ROWS.key -> "4",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
      val df = sql("""
        |SELECT SUM(l.id), COUNT(*) FROM range(40) l
        |JOIN (SELECT id % 1000 AS k FROM range(40)) r ON l.id = r.k
        |""".stripMargin)
      assert(countedInputs(df).size == 1)
      checkAnswer(df, Row(780L, 40L))
      val count = collectFirst(df.queryExecution.executedPlan) {
        case a: HashAggregateExec if a.logicalLink.exists(_.isInstanceOf[PartialCount]) => a
      }.get
      assert(count.longMetric("numPassthroughRows").value > 0L)
    }
  }

  test("aggregation through joins observes the ratio when column statistics are available") {
    withTable("fact", "dim") {
      spark.range(0, 512, 1, 2).selectExpr("id % 4 as k", "id as v").write.saveAsTable("fact")
      spark.range(0, 128, 1, 2).selectExpr("id % 4 as k").write.saveAsTable("dim")
      sql("ANALYZE TABLE dim COMPUTE STATISTICS FOR COLUMNS k")
      val query = "SELECT SUM(v) FROM fact JOIN dim ON fact.k = dim.k"
      withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
        Seq("-1.0" -> false, "0.01" -> false, "0.05" -> true).foreach { case (ratio, push) =>
          withSQLConf(reductionRatio -> ratio) {
            assert(spark.sessionState.conf.pushPartialAggregationThroughJoinEnabled ==
              (ratio.toDouble > 0))
            assert(countedInputs(sql(query)).nonEmpty == push)
          }
        }
      }
    }
  }

  test("the reduction ratio is disabled by default and rejects non-finite or excessive values") {
    assert(spark.conf.get(reductionRatio) == "0.0")
    Seq("1.01", "Infinity", "-Infinity", "NaN").foreach { ratio =>
      intercept[IllegalArgumentException](spark.conf.set(reductionRatio, ratio))
    }
  }

  test("unsupported aggregates and outer joins keep their original input") {
    withSQLConf(reductionRatio -> "1.0", SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
      val from = "FROM (SELECT id % 2 k, id v FROM range(20)) l " +
        "JOIN (SELECT id % 2 k FROM range(10)) r ON l.k = r.k"
      Seq(s"SELECT SUM(DISTINCT v) $from", s"SELECT TRY_SUM(v) $from", s"SELECT AVG(v) $from",
        s"SELECT SUM(v) ${from.replace("JOIN", "LEFT JOIN")}").foreach { query =>
        assert(countedInputs(sql(query)).isEmpty)
      }
    }
  }

  test("ANSI repeated addition checks the running sum, including cancellation") {
    val max = Long.MaxValue
    val min = Long.MinValue
    assert(SumWithMultiplicity.addRepeated(min, max, 2, null) == max - 1)
    assert(SumWithMultiplicity.addRepeated(max, min + 1, 2, null) == min + 1)
    val e = intercept[SparkArithmeticException] {
      SumWithMultiplicity.addRepeated(0, max, 2, null)
    }
    assert(e.getCondition == "ARITHMETIC_OVERFLOW")
  }
}
