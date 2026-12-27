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

import java.math.{BigDecimal => JBigDecimal}

import org.apache.spark.SparkArithmeticException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.aggregate.Sum
import org.apache.spark.sql.catalyst.trees.TreePattern.DYNAMIC_PRUNING_SUBQUERY
import org.apache.spark.sql.catalyst.util.resourceToString
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.aggregate.{BaseAggregateExec, HashAggregateExec, MergeDecimalSum, PartialAggregate, SumWithMultiplicity}
import org.apache.spark.sql.execution.exchange.{ReusedExchangeExec, ShuffleExchangeExec}
import org.apache.spark.sql.execution.joins.{BaseJoinExec, BroadcastHashJoinExec}
import org.apache.spark.sql.execution.metric.SQLShuffleWriteMetricsReporter.SHUFFLE_RECORDS_WRITTEN
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class PushPartialAggregationThroughJoinSuite
    extends QueryTest with SharedSparkSession with AdaptiveSparkPlanHelper with TPCDSSchema {
  private val reductionRatio = SQLConf.PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN_MAX_REDUCTION_RATIO.key

  private def partialAggs(df: DataFrame): Seq[PartialAggregate] =
    df.queryExecution.optimizedPlan.collectWithSubqueries { case p: PartialAggregate => p }

  private def joinOutputRows(df: DataFrame): Long =
    collect(df.queryExecution.executedPlan) {
      case j: BaseJoinExec => j.longMetric("numOutputRows").value
    }.sum

  private def shuffleRecordsWritten(df: DataFrame): Long =
    collect(df.queryExecution.executedPlan) {
      case s: ShuffleExchangeExec => s.longMetric(SHUFFLE_RECORDS_WRITTEN).value
    }.sum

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
        |  SUM(f.net_paid) FILTER (WHERE d.state <> 0),
        |  SUM(f.net_paid) FILTER (WHERE f.zip <> 0)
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
            assert(partialAggs(df).isEmpty)
            val rows = df.collect().toSeq
            (rows, joinOutputRows(df), shuffleRecordsWritten(df))
          }
          withSQLConf(reductionRatio -> "1.0") {
            val df = sql(query)
            val pushed = partialAggs(df)
            assert(pushed.size == 2)
            assert(pushed.exists(_.output.exists(_.name == "partial_sum")))
            assert(pushed.exists(_.output.exists(_.name == "multiplicity")))
            checkAnswer(df, baseline._1)
            assert(joinOutputRows(df) < baseline._2 / 10)
            assert(shuffleRecordsWritten(df) < baseline._3 / 4)
            if (aqe) {
              assert(exists(df.queryExecution.executedPlan)(_.isInstanceOf[BroadcastHashJoinExec]))
            }
          }
        }
      }
    }
  }

  test("same-side pushdown handles wide decimal SUM, integral SUM and nested joins (Q4/Q23/Q54)") {
    withTempView("sales", "cust", "addr", "dt") {
      spark.range(0, 2000, 1, 2).selectExpr(
        "cast(id % 10 as int) AS c_sk",
        "cast(id % 5 as int) AS d_sk",
        "cast(id % 7 + 1 as int) AS qty",
        "if(id % 11 = 0, null, cast((id % 13) + 0.25 as decimal(7, 2))) AS price",
        "if(id % 13 = 0, null, cast((id % 17) + 0.50 as decimal(7, 2))) AS list_price",
        "cast((id % 5) + 0.10 as decimal(7, 2)) AS cost",
        "cast((id % 3) + 0.05 as decimal(7, 2)) AS disc")
        .createOrReplaceTempView("sales")
      spark.range(0, 10, 1, 2).selectExpr(
        "cast(id as int) AS c_sk", "cast(id % 4 as int) AS a_sk", "concat('c', id) AS c_id")
        .createOrReplaceTempView("cust")
      spark.range(0, 4, 1, 2).selectExpr(
        "cast(id as int) AS a_sk", "concat('st', id) AS state")
        .createOrReplaceTempView("addr")
      spark.range(0, 5, 1, 2).selectExpr(
        "cast(id as int) AS d_sk", "cast(2000 + (id % 2) as int) AS d_year")
        .createOrReplaceTempView("dt")

      // Q4-like wide decimal expression + Q23a-like qty*price + Q54-like nested SMJ + BHJ chain.
      val q4Style = """
        |SELECT c.c_id, d.d_year,
        |  SUM(((s.list_price - s.cost - s.disc) + s.price) / 2),
        |  SUM(s.qty * s.price),
        |  SUM(s.price),
        |  COUNT(*)
        |FROM sales s
        |JOIN cust c ON s.c_sk = c.c_sk
        |JOIN addr a ON c.a_sk = a.a_sk
        |JOIN dt d ON s.d_sk = d.d_sk
        |WHERE d.d_year = 2000
        |GROUP BY c.c_id, d.d_year
        |""".stripMargin

      for (aqe <- Seq(false, true); ansi <- Seq(false, true); codegen <- Seq(false, true)) {
        withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
          SQLConf.ANSI_ENABLED.key -> ansi.toString,
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.SHUFFLE_PARTITIONS.key -> "2",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
          val baseline = withSQLConf(reductionRatio -> "0.0") {
            val df = sql(q4Style)
            assert(partialAggs(df).isEmpty)
            val rows = df.collect().toSeq
            (rows, shuffleRecordsWritten(df), joinOutputRows(df))
          }
          withSQLConf(reductionRatio -> "1.0") {
            val df = sql(q4Style)
            val pushed = partialAggs(df)
            assert(pushed.size == 1, s"Plan:\n${df.queryExecution.optimizedPlan}")
            assert(pushed.head.aggregateFunctions.exists(_.isInstanceOf[Sum]))
            assert(df.queryExecution.optimizedPlan.exists {
              case agg: org.apache.spark.sql.catalyst.plans.logical.Aggregate =>
                agg.aggregateExpressions.exists(_.exists(_.isInstanceOf[MergeDecimalSum]))
              case _ => false
            })
            checkAnswer(df, baseline._1)
            assert(shuffleRecordsWritten(df) < baseline._2 / 5)
            assert(joinOutputRows(df) < baseline._3 / 5)
          }
        }
      }
    }
  }

  test("same-side pushdown preserves ANSI overflow semantics for filtered-out and surviving rows") {
    withTempView("fact_long", "fact_dec", "dim") {
      sql(s"SELECT * FROM VALUES (1, ${Long.MaxValue}L), (1, 1L), (2, 10L), (2, 20L), " +
        "(3, CAST(NULL AS BIGINT)), (3, CAST(NULL AS BIGINT)) AS t(k, v)")
        .createOrReplaceTempView("fact_long")
      val maxDec = "9" * 38
      sql(s"""
        |SELECT * FROM VALUES
        |  (1, CAST($maxDec AS DECIMAL(38, 0))),
        |  (1, CAST(1 AS DECIMAL(38, 0))),
        |  (2, CAST(12 AS DECIMAL(38, 0))),
        |  (2, CAST(57 AS DECIMAL(38, 0))),
        |  (3, CAST(NULL AS DECIMAL(38, 0))),
        |  (3, CAST(NULL AS DECIMAL(38, 0))) AS t(k, v)
        |""".stripMargin).createOrReplaceTempView("fact_dec")
      sql("SELECT * FROM VALUES (2), (3) AS t(k)").createOrReplaceTempView("dim")

      for (ansi <- Seq(false, true); codegen <- Seq(false, true)) {
        withSQLConf(
          reductionRatio -> "1.0",
          SQLConf.ANSI_ENABLED.key -> ansi.toString,
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen.toString) {
          // Key 1 overflows in partial agg before join, but dim filters it out -> MUST NOT throw.
          val longFiltered = sql("SELECT f.k, SUM(f.v) FROM fact_long f JOIN dim d ON f.k = d.k " +
            "GROUP BY f.k")
          assert(partialAggs(longFiltered).nonEmpty)
          checkAnswer(longFiltered, Seq(Row(2, 30L), Row(3, null)))

          val decFiltered = sql("SELECT f.k, SUM(f.v) FROM fact_dec f JOIN dim d ON f.k = d.k " +
            "GROUP BY f.k")
          assert(partialAggs(decFiltered).nonEmpty,
            s"decFiltered plan (ansi=$ansi, codegen=$codegen):\n" +
              decFiltered.queryExecution.optimizedPlan)
          checkAnswer(decFiltered, Seq(Row(2, new JBigDecimal("69")), Row(3, null)))

          // Key 1 survives the join -> MUST throw in ANSI mode, wrap/null in non-ANSI mode.
          val longSurviving = sql("SELECT f.k, SUM(f.v) FROM fact_long f " +
            "JOIN (SELECT * FROM VALUES (1), (99) AS t(k)) d ON f.k = d.k GROUP BY f.k")
          assert(partialAggs(longSurviving).nonEmpty)
          if (ansi) {
            val e = intercept[Exception](longSurviving.collect())
            assert(e.getMessage.contains("ARITHMETIC_OVERFLOW") ||
              Option(e.getCause).exists(_.getMessage.contains("ARITHMETIC_OVERFLOW")))
          } else {
            checkAnswer(longSurviving, Seq(Row(1, Long.MinValue)))
          }

          val decSurviving = sql("SELECT f.k, SUM(f.v) FROM fact_dec f " +
            "JOIN (SELECT * FROM VALUES (1), (99) AS t(k)) d ON f.k = d.k GROUP BY f.k")
          assert(partialAggs(decSurviving).nonEmpty)
          if (ansi) {
            val e = intercept[Exception](decSurviving.collect())
            assert(e.getMessage.contains("ARITHMETIC_OVERFLOW") ||
              Option(e.getCause).exists(_.getMessage.contains("ARITHMETIC_OVERFLOW")))
          } else {
            checkAnswer(decSurviving, Seq(Row(1, null)))
          }
        }
      }
    }
  }

  test("same-side pushdown skips potentially throwing expressions before join in ANSI") {
    withTempView("fact", "dim") {
      sql(s"SELECT * FROM VALUES (1, 0, ${Int.MaxValue}), (2, 2, 5), (2, 2, 7) AS t(k, d, x)")
        .createOrReplaceTempView("fact")
      sql("SELECT * FROM VALUES (2) AS t(k)").createOrReplaceTempView("dim")

      withSQLConf(
        reductionRatio -> "1.0",
        SQLConf.ANSI_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
        // Key 1 would throw DIVIDE_BY_ZERO or ARITHMETIC_OVERFLOW if evaluated before join.
        val divDf = sql("SELECT f.k, SUM(CAST(10 / f.d AS INT)) FROM fact f " +
          "JOIN dim d ON f.k = d.k GROUP BY f.k")
        assert(!partialAggs(divDf).exists(_.output.exists(_.name == "partial_sum")))
        checkAnswer(divDf, Seq(Row(2, 10L)))

        val addDf = sql("SELECT f.k, SUM(f.x + 1) FROM fact f " +
          "JOIN dim d ON f.k = d.k GROUP BY f.k")
        assert(!partialAggs(addDf).exists(_.output.exists(_.name == "partial_sum")))
        checkAnswer(addDf, Seq(Row(2, 14L)))
      }
    }
  }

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
        assert(partialAggs(grouped).nonEmpty)
        checkAnswer(grouped, Seq(Row(null, 10L, 2L, 2L), Row(1, null, 0L, 2L)))

        val empty = sql("SELECT SUM(l.v), COUNT(*) FROM l JOIN r ON l.k = r.k + 10")
        checkAnswer(empty, Row(null, 0L))

        val scalar = sql("SELECT (SELECT SUM(l.v) FROM l JOIN r ON l.k <=> r.k)")
        assert(partialAggs(scalar).nonEmpty)
        checkAnswer(scalar, Row(10L))
      }
    }
  }

  test("adaptive partial aggregation passes through unreduced rows for same-side and count") {
    withSQLConf(
      reductionRatio -> "1.0",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key -> "true",
      SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_MIN_ROWS.key -> "4",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
      val df = sql("""
        |SELECT SUM(l.v), SUM(CAST(l.v AS DECIMAL(18, 2))), COUNT(*)
        |FROM (SELECT id % 1000 AS k, CAST(id AS INT) AS v FROM range(40)) l
        |JOIN (SELECT id % 1000 AS k FROM range(40)) r ON l.k = r.k
        |""".stripMargin)
      assert(partialAggs(df).nonEmpty)
      checkAnswer(df, Row(780L, new JBigDecimal("780.00"), 40L))
      val passthroughs = collect(df.queryExecution.executedPlan) {
        case a: HashAggregateExec if a.logicalLink.exists(_.isInstanceOf[PartialAggregate]) =>
          a.longMetric("numPassthroughRows").value
      }
      assert(passthroughs.nonEmpty && passthroughs.exists(_ > 0L))
    }
  }

  test("same-side partial aggregation coexists with dynamic partition pruning") {
    withTable("dpp_fact", "dpp_dim", "dpp_cust") {
      spark.range(0, 400, 1, 2).selectExpr(
        "cast(id % 10 as int) AS c_sk",
        "cast(id % 4 as int) AS d_sk",
        "cast((id % 5) + 1.00 as decimal(7, 2)) AS amount")
        .write.partitionBy("d_sk").format("parquet").saveAsTable("dpp_fact")
      spark.range(0, 4, 1, 1).selectExpr(
        "cast(id as int) AS d_sk", "cast(2000 + id as int) AS yr")
        .write.format("parquet").saveAsTable("dpp_dim")
      spark.range(0, 200, 1, 2).selectExpr(
        "cast(id as int) AS c_sk", "concat('customer_name_', repeat('x', 80), id) AS name")
        .write.format("parquet").saveAsTable("dpp_cust")

      val query = """
        |SELECT c.name, SUM(f.amount)
        |FROM dpp_fact f
        |JOIN dpp_dim d ON f.d_sk = d.d_sk
        |JOIN dpp_cust c ON f.c_sk = c.c_sk
        |WHERE d.yr = 2001
        |GROUP BY c.name
        |""".stripMargin

      withSQLConf(
        SQLConf.DYNAMIC_PARTITION_PRUNING_ENABLED.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_REUSE_BROADCAST_ONLY.key -> "true",
        SQLConf.DYNAMIC_PARTITION_PRUNING_FALLBACK_FILTER_RATIO.key -> "10.0",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "2048",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
        val expected = withSQLConf(reductionRatio -> "0.0") { sql(query).collect().toSeq }
        withSQLConf(reductionRatio -> "1.0") {
          val df = sql(query)
          assert(df.queryExecution.optimizedPlan.containsPattern(DYNAMIC_PRUNING_SUBQUERY))
          assert(partialAggs(df).exists(_.output.exists(_.name == "partial_sum")))
          checkAnswer(df, expected)
        }
      }
    }
  }

  test("exchange reuse matches identical PartialAggregate shuffles") {
    withTempView("fact", "dim") {
      spark.range(0, 200, 1, 2).selectExpr("id % 5 AS k", "id AS v")
        .createOrReplaceTempView("fact")
      spark.range(0, 5, 1, 2).selectExpr("id AS k", "id AS d")
        .createOrReplaceTempView("dim")

      val query = """
        |WITH agg AS (
        |  SELECT d.d, SUM(f.v) AS s FROM fact f JOIN dim d ON f.k = d.k GROUP BY d.d
        |)
        |SELECT a1.d, a1.s + a2.s FROM agg a1 JOIN agg a2 ON a1.d = a2.d
        |""".stripMargin

      withSQLConf(
        reductionRatio -> "1.0",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true") {
        val df = sql(query)
        assert(partialAggs(df).nonEmpty)
        assert(exists(df.queryExecution.executedPlan)(_.isInstanceOf[ReusedExchangeExec]))
        val expected = withSQLConf(reductionRatio -> "0.0") { sql(query).collect().toSeq }
        checkAnswer(df, expected)
      }
    }
  }

  test("aggregation through joins observes the ratio when column statistics are available") {
    withTable("fact", "dim") {
      spark.range(0, 512, 1, 2).selectExpr("id % 4 as k", "id as v").write.saveAsTable("fact")
      spark.range(0, 128, 1, 2).selectExpr("id % 4 as k").write.saveAsTable("dim")
      sql("ANALYZE TABLE fact COMPUTE STATISTICS FOR COLUMNS k")
      sql("ANALYZE TABLE dim COMPUTE STATISTICS FOR COLUMNS k")
      val query = "SELECT SUM(v) FROM fact JOIN dim ON fact.k = dim.k"
      withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
        Seq("-1.0" -> false, "0.005" -> false, "0.05" -> true).foreach { case (ratio, push) =>
          withSQLConf(reductionRatio -> ratio) {
            assert(spark.sessionState.conf.pushPartialAggregationThroughJoinEnabled ==
              (ratio.toDouble > 0))
            assert(partialAggs(sql(query)).nonEmpty == push)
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
        assert(partialAggs(sql(query)).isEmpty)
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

  test("outer shuffle join gets opposite-side PartialCount ahead of inner joins without CBO") {
    // Models Q24a/Q24b under CBO_OFF ratio=1.0: fact JOIN inner_pk (SMJ) JOIN outer_dup (SMJ).
    // outer_dup must claim the multiplicity slot rather than being preempted by inner_pk.
    withTempView("ss", "sr", "ca") {
      spark.range(0, 200, 1, 2).selectExpr(
        "id % 200 AS ticket", "id % 4 AS zip", "cast((id % 7) + 1.00 as decimal(7, 2)) AS net_paid")
        .createOrReplaceTempView("ss")
      spark.range(0, 200, 1, 2).selectExpr("id % 200 AS sr_ticket")
        .createOrReplaceTempView("sr")
      spark.range(0, 400, 1, 2).selectExpr("id % 4 AS ca_zip", "id % 2 AS ca_state")
        .createOrReplaceTempView("ca")

      val query = """
        |SELECT ca.ca_state, SUM(ss.net_paid)
        |FROM ss
        |JOIN sr ON ss.ticket = sr.sr_ticket
        |JOIN ca ON ss.zip = ca.ca_zip
        |GROUP BY ca.ca_state
        |""".stripMargin

      withSQLConf(
        SQLConf.CBO_ENABLED.key -> "false",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
        val baseline = withSQLConf(reductionRatio -> "0.0") {
          val df = sql(query)
          (df.collect().toSeq, joinOutputRows(df))
        }
        withSQLConf(reductionRatio -> "1.0") {
          val df = sql(query)
          checkAnswer(df, baseline._1)
          val counted = partialAggs(df).filter(_.output.exists(_.name == "multiplicity"))
          assert(counted.size == 1)
          assert(counted.head.output.exists(_.name == "ca_zip"),
            s"Expected outer dimension ca to get PartialCount, got:\n${counted.mkString("\n")}")
          assert(joinOutputRows(df) < baseline._2 / 10)
        }
      }
    }
  }

  test("TPC-DS SF100 CBO plans push partial aggregation and dedup at ratio 0.5") {
    val tableNames = Seq(
      "store_sales", "catalog_sales", "web_sales", "store_returns",
      "customer", "customer_address", "customer_demographics", "date_dim", "item", "store")
    try {
      tableNames.foreach { name =>
        val partCols = tablePartitionColumns.getOrElse(name, Nil)
        val partClause =
          if (partCols.nonEmpty) s"PARTITIONED BY (${partCols.mkString(", ")})" else ""
        sql(s"CREATE TABLE `$name` (${tableColumns(name)}) USING parquet $partClause")
        spark.sessionState.catalog.alterTableStats(
          TableIdentifier(name), Some(TPCDSTableStats.sf100TableStats(name)))
      }

      def readTpcds(dir: String, q: String): String =
        resourceToString(s"$dir/$q.sql", classLoader = Thread.currentThread().getContextClassLoader)

      def countPreShuffleDedup(df: DataFrame): Int = {
        collect(df.queryExecution.executedPlan) {
          case s: ShuffleExchangeExec if s.child.isInstanceOf[BaseAggregateExec] &&
              s.child.asInstanceOf[BaseAggregateExec].aggregateExpressions.isEmpty &&
              s.child.logicalLink.isEmpty => s
        }.size
      }

      withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.JOIN_REORDER_ENABLED.key -> "false",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> (10L * 1024 * 1024).toString,
        reductionRatio -> "0.5") {
        // Logical pushdown queries (same-side and opposite-side)
        val aggQueries = Seq(
          ("tpcds", "q4"), ("tpcds", "q11"), ("tpcds", "q23a"), ("tpcds", "q23b"),
          ("tpcds", "q24a"), ("tpcds", "q24b"), ("tpcds", "q31"), ("tpcds", "q54"),
          ("tpcds", "q74"))
        aggQueries.foreach { case (dir, q) =>
          val df = sql(readTpcds(dir, q))
          val pushed = partialAggs(df)
          assert(pushed.nonEmpty,
            s"Expected PartialAggregate in $q at ratio=0.5:\n" +
              df.queryExecution.optimizedPlan.treeString(verbose = false, addSuffix = true))
          if (q == "q54") {
            // At SF100 my_customers is broadcast so push stops above my_customers BHJ and below
            // customer_address SMJ; when my_customers is not broadcast (as at SF5000), push must
            // descend depth-2 all the way onto store_sales.
            assert(pushed.exists(_.output.exists(_.name == "partial_sum")),
              s"Expected Q54 same-side PartialAggregate, got:\n${pushed.mkString("\n")}")
            withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
              val q54Smj = sql(readTpcds(dir, q))
              val pushedSmj = partialAggs(q54Smj)
              assert(pushedSmj.exists(_.output.exists(_.name == "ss_customer_sk")),
                s"Expected Q54 depth-2 push onto store_sales, got:\n${pushedSmj.mkString("\n")}")
            }
          }
          if (q == "q24a" || q == "q24b") {
            assert(pushed.exists(_.output.exists(_.name == "multiplicity")),
              s"Expected opposite-side PartialCount in $q")
            withSQLConf(
              SQLConf.CBO_ENABLED.key -> "false",
              SQLConf.PLAN_STATS_ENABLED.key -> "false",
              SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key -> "true",
              reductionRatio -> "0.5") {
              val noCboHalf = sql(readTpcds(dir, q))
              val pas = partialAggs(noCboHalf)
              assert(pas.nonEmpty && pas.forall(_.output.exists(_.name == "multiplicity")),
                s"Expected only opposite-side PartialCount in $q under CBO_OFF 0.5, got:\n" +
                  pas.mkString("\n"))
              assert(pas.exists(_.output.exists(_.name == "ca_zip")),
                s"Expected customer_address PartialCount in $q under CBO_OFF 0.5, got:\n" +
                  pas.mkString("\n"))
            }
            withSQLConf(
              SQLConf.CBO_ENABLED.key -> "false",
              SQLConf.PLAN_STATS_ENABLED.key -> "false",
              SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key -> "false",
              reductionRatio -> "0.5") {
              assert(partialAggs(sql(readTpcds(dir, q))).isEmpty,
                s"Did not expect PartialAggregate in $q under CBO_OFF 0.5 without adaptive agg")
            }
            withSQLConf(
              SQLConf.CBO_ENABLED.key -> "false",
              SQLConf.PLAN_STATS_ENABLED.key -> "false",
              reductionRatio -> "1.0") {
              val noCbo = sql(readTpcds(dir, q))
              val counted = partialAggs(noCbo).filter(_.output.exists(_.name == "multiplicity"))
              assert(counted.exists(_.output.exists(_.name == "ca_zip")),
                s"Expected customer_address PartialCount in $q under CBO_OFF 1.0, got:\n" +
                  counted.mkString("\n"))
            }
          }
          if (q == "q4" || q == "q11" || q == "q74") {
            withSQLConf(
              SQLConf.CBO_ENABLED.key -> "false",
              SQLConf.PLAN_STATS_ENABLED.key -> "false",
              SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key -> "true",
              reductionRatio -> "0.5") {
              assert(partialAggs(sql(readTpcds(dir, q))).isEmpty,
                s"Did not expect speculative PartialAggregate in $q under CBO_OFF 0.5")
            }
          }
        }

        // Physical pre-shuffle deduplication queries (LeftSemi, LeftAnti, ExistenceJoin, Union,
        // INTERSECT).
        val dedupQueries = Seq(
          ("tpcds", "q10"), ("tpcds-v2.7.0", "q10a"),
          ("tpcds-v2.7.0", "q14"), ("tpcds", "q14a"), ("tpcds", "q14b"),
          ("tpcds", "q35"), ("tpcds-v2.7.0", "q35a"),
          ("tpcds", "q69"))
        dedupQueries.foreach { case (dir, q) =>
          val df = sql(readTpcds(dir, q))
          assert(countPreShuffleDedup(df) > 0,
            s"Expected pre-shuffle dedup in $q at ratio=0.5")
        }
      }
    } finally {
      tableNames.foreach { name =>
        spark.sessionState.catalog.dropTable(TableIdentifier(name), true, true)
      }
    }
  }

  test("small asymmetric inner shuffle join gets PartialCount under CBO_OFF ratio 0.5") {
    withTempView("big_fact", "small_dim", "small_fact") {
      // big_fact is >100x larger than small_dim under SizeInBytesOnly stats; small_fact is 1x.
      spark.range(0, 20000, 1, 2).selectExpr(
        "id % 8 AS zip",
        "cast((id % 7) + 1.00 as decimal(7, 2)) AS net_paid")
        .createOrReplaceTempView("big_fact")
      spark.range(0, 100, 1, 2).selectExpr("id % 8 AS ca_zip", "id % 2 AS ca_state")
        .createOrReplaceTempView("small_dim")
      spark.range(0, 100, 1, 2).selectExpr(
        "id % 8 AS zip",
        "cast((id % 7) + 1.00 as decimal(7, 2)) AS net_paid")
        .createOrReplaceTempView("small_fact")

      val asymQuery =
        """SELECT d.ca_state, SUM(f.net_paid)
          |FROM big_fact f
          |JOIN small_dim d ON f.zip = d.ca_zip
          |GROUP BY d.ca_state
          |""".stripMargin
      val symQuery =
        """SELECT d.ca_state, SUM(f.net_paid)
          |FROM small_fact f
          |JOIN small_dim d ON f.zip = d.ca_zip
          |GROUP BY d.ca_state
          |""".stripMargin

      withSQLConf(
        SQLConf.CBO_ENABLED.key -> "false",
        SQLConf.PLAN_STATS_ENABLED.key -> "false",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
        val baseline = withSQLConf(reductionRatio -> "0.0") {
          val df = sql(asymQuery)
          (df.collect().toSeq, joinOutputRows(df))
        }
        // Enabled with adaptivePartialAggregation -> pushes PartialCount on small_dim only.
        withSQLConf(
          SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key -> "true",
          reductionRatio -> "0.5") {
          val df = sql(asymQuery)
          checkAnswer(df, baseline._1)
          val pas = partialAggs(df)
          assert(pas.size == 1 && pas.head.output.exists(_.name == "multiplicity"))
          assert(pas.head.output.exists(_.name == "ca_zip"))
          assert(joinOutputRows(df) < baseline._2 / 5)

          // Symmetric join (otherSide < 100x side) does not trigger the heuristic.
          assert(partialAggs(sql(symQuery)).isEmpty)
        }
        // Disabled without adaptivePartialAggregation.
        withSQLConf(
          SQLConf.ADAPTIVE_PARTIAL_AGGREGATION_ENABLED.key -> "false",
          reductionRatio -> "0.5") {
          assert(partialAggs(sql(asymQuery)).isEmpty)
        }
      }
    }
  }
}
