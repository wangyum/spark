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
import org.apache.spark.sql.catalyst.plans.LeftSemi
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.exchange.{ReusedExchangeExec, ShuffleExchangeExec}
import org.apache.spark.sql.execution.joins.BaseJoinExec
import org.apache.spark.sql.execution.metric.SQLShuffleWriteMetricsReporter.SHUFFLE_RECORDS_WRITTEN
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

class InsertPartialDeduplicationSuite
    extends QueryTest with SharedSparkSession with AdaptiveSparkPlanHelper {
  private val reductionRatio = SQLConf.PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN_MAX_REDUCTION_RATIO.key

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
          val baselineRecords = withSQLConf(reductionRatio -> "0.0") {
            val df = sql(query)
            val rows = df.collect()
            assert(rows.length == 8)
            semiJoinShuffle(df.queryExecution.executedPlan)
              .longMetric(SHUFFLE_RECORDS_WRITTEN).value
          }
          withSQLConf(reductionRatio -> "1.0") {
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
        val expected = withSQLConf(reductionRatio -> "0.0") { sql(query).collect().toSeq }
        withSQLConf(reductionRatio -> "1.0", SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true") {
          val df = sql(query)
          checkAnswer(df, expected)
          val plan = df.queryExecution.executedPlan
          assert(exists(plan)(_.isInstanceOf[ReusedExchangeExec]))
          assert(!semiJoinShuffle(plan).child.isInstanceOf[BaseAggregateExec])
        }
      }
    }
  }
}
