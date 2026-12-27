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

package org.apache.spark.sql.execution.aggregate

import org.apache.spark.sql.{QueryTest, Row}
import org.apache.spark.sql.catalyst.plans.{ExistenceJoin, LeftAnti, LeftSemi}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.exchange.{ReusedExchangeExec, ShuffleExchangeExec}
import org.apache.spark.sql.execution.joins.{BaseJoinExec, BroadcastHashJoinExec}
import org.apache.spark.sql.execution.metric.SQLShuffleWriteMetricsReporter.SHUFFLE_RECORDS_WRITTEN
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class InsertPartialDeduplicationSuite
    extends QueryTest with SharedSparkSession with AdaptiveSparkPlanHelper {
  private val enabledConf = SQLConf.PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN_ENABLED.key
  private val reductionRatio = SQLConf.PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN_MAX_REDUCTION_RATIO.key

  private def withPushDisabled[T](f: => T): T =
    withSQLConf(enabledConf -> "false")(f)

  private def withPushRatio[T](ratio: String)(f: => T): T =
    withSQLConf(enabledConf -> "true", reductionRatio -> ratio)(f)

  private def withJoinConf(aqe: Boolean)(f: => Unit): Unit = {
    withSQLConf(
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString,
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.SHUFFLE_PARTITIONS.key -> "2",
      SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
      SQLConf.REPLACE_HASH_WITH_SORT_AGG_ENABLED.key -> "false") {
      f
    }
  }

  private def semiJoinShuffle(plan: SparkPlan): ShuffleExchangeExec = {
    val semi = collectFirst(plan) { case j: BaseJoinExec if j.joinType == LeftSemi => j }.get
    collectFirst(semi.right) { case s: ShuffleExchangeExec => s }.get
  }

  private def dedupShuffles(plan: SparkPlan): Seq[ShuffleExchangeExec] =
    collect(plan) {
      case s: ShuffleExchangeExec if s.child.isInstanceOf[HashAggregateExec] &&
          s.child.asInstanceOf[HashAggregateExec].aggregateExpressions.isEmpty &&
          s.child.logicalLink.isEmpty => s
    }

  test("map-side deduplication cuts the shuffle after a join on a semi-join's right side") {
    withTempView("probe", "sales", "items") {
      spark.range(0, 12, 1, 2).selectExpr("id as k").createOrReplaceTempView("probe")
      spark.range(0, 1000, 1, 2).selectExpr("id % 8 AS k", "id % 3 AS item")
        .createOrReplaceTempView("sales")
      spark.range(3).selectExpr("id as item").createOrReplaceTempView("items")
      val query = """
        |SELECT p.k FROM probe p LEFT SEMI JOIN (
        |  SELECT s.k FROM sales s JOIN items i ON s.item = i.item
        |) r ON p.k = r.k
        |""".stripMargin

      Seq(false, true).foreach { aqe =>
        withJoinConf(aqe) {
          val baselineRecords = withPushDisabled {
            val df = sql(query)
            val rows = df.collect()
            assert(rows.length == 8)
            semiJoinShuffle(df.queryExecution.executedPlan)
              .longMetric(SHUFFLE_RECORDS_WRITTEN).value
          }
          withPushRatio("1.0") {
            val df = sql(query)
            checkAnswer(df, (0L until 8L).map(Row(_)))
            val shuffle = semiJoinShuffle(df.queryExecution.executedPlan)
            assert(shuffle.child.isInstanceOf[HashAggregateExec])
            assert(shuffle.longMetric(SHUFFLE_RECORDS_WRITTEN).value < baselineRecords / 10)
          }
        }
      }
    }
  }

  test("AQE replanning retains pre-shuffle dedup at ratio 0.5 after broadcast stage materializes") {
    // Models Q10a / Q35a / Q69: date_dim broadcasts first and becomes a LogicalQueryStage
    // (dropping column attributeStats) before the LeftSemi/LeftAnti Union shuffle is created.
    withTable("aqe_cust", "aqe_ws", "aqe_cs", "aqe_dt") {
      spark.range(0, 50, 1, 2).selectExpr("cast(id as int) AS c_sk")
        .write.saveAsTable("aqe_cust")
      spark.range(0, 2000, 1, 2).selectExpr(
        "cast(id % 10 as int) AS c_sk", "cast(id % 20 as int) AS d_sk")
        .write.saveAsTable("aqe_ws")
      spark.range(0, 2000, 1, 2).selectExpr(
        "cast(id % 10 as int) AS c_sk", "cast(id % 20 as int) AS d_sk")
        .write.saveAsTable("aqe_cs")
      spark.range(0, 20, 1, 1).selectExpr(
        "cast(id as int) AS d_sk", "cast(id % 4 as int) AS qoy")
        .write.saveAsTable("aqe_dt")
      Seq("aqe_cust", "aqe_ws", "aqe_cs", "aqe_dt").foreach { t =>
        sql(s"ANALYZE TABLE $t COMPUTE STATISTICS FOR ALL COLUMNS")
      }

      val query = """
        |SELECT c.c_sk FROM aqe_cust c
        |WHERE EXISTS (
        |  SELECT 1 FROM (
        |    SELECT ws.c_sk FROM aqe_ws ws JOIN aqe_dt d ON ws.d_sk = d.d_sk WHERE d.qoy < 2
        |    UNION ALL
        |    SELECT cs.c_sk FROM aqe_cs cs JOIN aqe_dt d ON cs.d_sk = d.d_sk WHERE d.qoy < 2
        |  ) u
        |  WHERE u.c_sk = c.c_sk
        |)
        |""".stripMargin

      withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "4096",
        SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.REPLACE_HASH_WITH_SORT_AGG_ENABLED.key -> "false") {
        val baseline = withPushDisabled {
          val df = sql(query)
          val rows = df.collect().toSeq
          val recs = semiJoinShuffle(df.queryExecution.executedPlan)
            .longMetric(SHUFFLE_RECORDS_WRITTEN).value
          (rows, recs)
        }
        withPushRatio("0.5") {
          val df = sql(query)
          checkAnswer(df, baseline._1)
          val plan = df.queryExecution.executedPlan
          assert(exists(plan)(_.isInstanceOf[BroadcastHashJoinExec]))
          val shuffle = semiJoinShuffle(plan)
          val shuffleInput = shuffle.child match {
            case w: org.apache.spark.sql.execution.WholeStageCodegenExec => w.child
            case other => other
          }
          assert(shuffleInput.isInstanceOf[HashAggregateExec],
            s"Expected pre-shuffle dedup retained in Final Plan:\n$plan")
          assert(shuffle.longMetric(SHUFFLE_RECORDS_WRITTEN).value < baseline._2 / 10)
        }
      }
    }
  }

  test("AQE replanning retains pre-shuffle dedup when grouping keys come from broadcast stage") {
    // Models Q14 / Q14a / Q14b INTERSECT: item and date_dim broadcast first and become
    // LogicalQueryStages, and the shuffle's grouping keys (brand_id, class_id) originate from item.
    withTable("q14_ss", "q14_ws", "q14_item", "q14_dt") {
      spark.range(0, 2000, 1, 2).selectExpr(
        "cast(id % 20 as int) AS item_sk", "cast(id % 10 as int) AS d_sk")
        .write.saveAsTable("q14_ss")
      spark.range(0, 2000, 1, 2).selectExpr(
        "cast(id % 20 as int) AS item_sk", "cast(id % 10 as int) AS d_sk")
        .write.saveAsTable("q14_ws")
      spark.range(0, 20, 1, 1).selectExpr(
        "cast(id as int) AS item_sk",
        "cast(id % 4 as int) AS brand_id",
        "cast(id % 2 as int) AS class_id")
        .write.saveAsTable("q14_item")
      spark.range(0, 10, 1, 1).selectExpr(
        "cast(id as int) AS d_sk", "cast(1999 + (id % 3) as int) AS yr")
        .write.saveAsTable("q14_dt")
      Seq("q14_ss", "q14_ws", "q14_item", "q14_dt").foreach { t =>
        sql(s"ANALYZE TABLE $t COMPUTE STATISTICS FOR ALL COLUMNS")
      }

      val query = """
        |SELECT i.brand_id, i.class_id
        |FROM q14_ss s JOIN q14_item i ON s.item_sk = i.item_sk
        |  JOIN q14_dt d ON s.d_sk = d.d_sk WHERE d.yr BETWEEN 1999 AND 2000
        |INTERSECT
        |SELECT i.brand_id, i.class_id
        |FROM q14_ws w JOIN q14_item i ON w.item_sk = i.item_sk
        |  JOIN q14_dt d ON w.d_sk = d.d_sk WHERE d.yr BETWEEN 1999 AND 2000
        |""".stripMargin

      withSQLConf(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "4096",
        SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
        SQLConf.SHUFFLE_PARTITIONS.key -> "2",
        SQLConf.REPLACE_HASH_WITH_SORT_AGG_ENABLED.key -> "false") {
        val baseline = withPushDisabled {
          val df = sql(query)
          val rows = df.collect().toSeq
          val recs = semiJoinShuffle(df.queryExecution.executedPlan)
            .longMetric(SHUFFLE_RECORDS_WRITTEN).value
          (rows, recs)
        }
        withPushRatio("0.5") {
          val df = sql(query)
          checkAnswer(df, baseline._1)
          val plan = df.queryExecution.executedPlan
          assert(exists(plan)(_.isInstanceOf[BroadcastHashJoinExec]))
          val shuffle = semiJoinShuffle(plan)
          val shuffleInput = shuffle.child match {
            case w: org.apache.spark.sql.execution.WholeStageCodegenExec => w.child
            case other => other
          }
          assert(shuffleInput.isInstanceOf[HashAggregateExec],
            s"Expected Q14-style pre-shuffle dedup retained in Final Plan:\n$plan")
          assert(shuffle.longMetric(SHUFFLE_RECORDS_WRITTEN).value < baseline._2 / 10)
        }
      }
    }
  }

  test("ExistenceJoin and LeftAnti right subtrees get pre-shuffle deduplication") {
    withTempView("cust", "ws", "cs") {
      spark.range(0, 20, 1, 2).selectExpr("id AS c_sk").createOrReplaceTempView("cust")
      spark.range(0, 1000, 1, 2).selectExpr("id % 5 AS c_sk").createOrReplaceTempView("ws")
      spark.range(0, 1000, 1, 2).selectExpr("(id % 5) + 3 AS c_sk").createOrReplaceTempView("cs")

      // OR of two EXISTS compiles to ExistenceJoin (Q10/Q35 pattern).
      val existenceQuery = """
        |SELECT c.c_sk FROM cust c
        |WHERE EXISTS (SELECT 1 FROM ws WHERE ws.c_sk = c.c_sk)
        |   OR EXISTS (SELECT 1 FROM cs WHERE cs.c_sk = c.c_sk)
        |""".stripMargin

      // NOT EXISTS compiles to LeftAnti (Q69 pattern).
      val antiQuery = """
        |SELECT c.c_sk FROM cust c
        |WHERE NOT EXISTS (SELECT 1 FROM ws WHERE ws.c_sk = c.c_sk)
        |""".stripMargin

      Seq(false, true).foreach { aqe =>
        withJoinConf(aqe) {
          val expectedEx = withPushDisabled { sql(existenceQuery).collect() }
          withPushRatio("1.0") {
            val df = sql(existenceQuery)
            checkAnswer(df, expectedEx)
            val plan = df.queryExecution.executedPlan
            assert(exists(plan) {
              case j: BaseJoinExec => j.joinType.isInstanceOf[ExistenceJoin]
              case _ => false
            })
            assert(dedupShuffles(plan).size == 2)
          }

          val expectedAnti = withPushDisabled { sql(antiQuery).collect() }
          withPushRatio("1.0") {
            val df = sql(antiQuery)
            checkAnswer(df, expectedAnti)
            val plan = df.queryExecution.executedPlan
            assert(exists(plan) {
              case j: BaseJoinExec => j.joinType == LeftAnti
              case _ => false
            })
            assert(dedupShuffles(plan).size == 1)
          }
        }
      }
    }
  }

  test("a multiplicity-sensitive consumer protects a shared shuffle") {
    withTempView("probe", "build") {
      spark.range(0, 80, 1, 2).selectExpr("id % 8 AS k").createOrReplaceTempView("probe")
      spark.range(0, 40, 1, 2).selectExpr("id % 4 AS k").createOrReplaceTempView("build")
      val query = """
        |SELECT p.k FROM probe p LEFT SEMI JOIN build b ON p.k = b.k
        |UNION ALL
        |SELECT p.k FROM probe p JOIN build b ON p.k = b.k
        |""".stripMargin

      withJoinConf(aqe = false) {
        val expected = withPushDisabled { sql(query).collect().toSeq }
        withSQLConf(
          enabledConf -> "true",
          reductionRatio -> "1.0",
          SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true") {
          val df = sql(query)
          checkAnswer(df, expected)
          val plan = df.queryExecution.executedPlan
          assert(exists(plan)(_.isInstanceOf[ReusedExchangeExec]))
          assert(!semiJoinShuffle(plan).child.isInstanceOf[BaseAggregateExec])
        }
      }
    }
  }

  test("multi-DISTINCT through ExpandExec and LeftOuter DISTINCT get pre-shuffle deduplication") {
    withTempView("l", "r") {
      spark.range(0, 600, 1, 2).selectExpr("id % 8 AS k", "id % 5 AS a", "id % 3 AS b")
        .createOrReplaceTempView("l")
      spark.range(0, 400, 1, 2).selectExpr("id % 6 AS k", "id % 4 AS c")
        .createOrReplaceTempView("r")

      val multiDistinct =
        "SELECT COUNT(DISTINCT l.a), COUNT(DISTINCT r.c) FROM l LEFT OUTER JOIN r ON l.k = r.k"
      val outerDistinct =
        "SELECT DISTINCT l.a, r.c FROM l LEFT OUTER JOIN r ON l.k = r.k"

      withJoinConf(aqe = false) {
        Seq(multiDistinct, outerDistinct).foreach { q =>
          val expected = withPushDisabled { sql(q).collect().toSeq }
          withPushRatio("1.0") {
            val df = sql(q)
            checkAnswer(df, expected)
            assert(dedupShuffles(df.queryExecution.executedPlan).size == 2)
          }
        }
      }
    }
  }
}
