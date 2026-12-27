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

package org.apache.spark.sql.catalyst.statsEstimation

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeMap, AttributeReference, EqualTo, In, IsNotNull, LessThanOrEqual, Literal, Remainder}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Count, Partial}
import org.apache.spark.sql.catalyst.plans.{AsOfJoinDirection, Inner, LeftOuter, PlanTest}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.{AggregateEstimation, SizeInBytesOnlyStatsPlanVisitor}
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils._
import org.apache.spark.sql.catalyst.util.{CharVarcharReadMode, CharVarcharUtils}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{CharType, IntegerType, LongType, StringType}


class AggregateEstimationSuite extends StatsEstimationTestBase with PlanTest {

  /** Columns for testing */
  private val columnInfo: AttributeMap[ColumnStat] = AttributeMap(Seq(
    attr("key11") -> ColumnStat(distinctCount = Some(2), min = Some(1), max = Some(2),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
    attr("key12") -> ColumnStat(distinctCount = Some(4), min = Some(10), max = Some(40),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
    attr("key21") -> ColumnStat(distinctCount = Some(2), min = Some(1), max = Some(2),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
    attr("key22") -> ColumnStat(distinctCount = Some(2), min = Some(10), max = Some(20),
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
    attr("key31") -> ColumnStat(distinctCount = Some(0), min = None, max = None,
      nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
    attr("key32") -> ColumnStat(distinctCount = Some(0), min = None, max = None,
      nullCount = Some(4), avgLen = Some(4), maxLen = Some(4)),
    attr("key33") -> ColumnStat(distinctCount = Some(2), min = None, max = None,
      nullCount = Some(2), avgLen = Some(4), maxLen = Some(4))
  ))

  private val nameToAttr: Map[String, Attribute] = columnInfo.map(kv => kv._1.name -> kv._1)
  private val nameToColInfo: Map[String, (Attribute, ColumnStat)] =
    columnInfo.map(kv => kv._1.name -> kv)

  test("SPARK-26894: propagate child stats for aliases in Aggregate") {
    val tableColumns = Seq("key11", "key12")
    val groupByColumns = Seq("key11")
    val attributes = groupByColumns.map(nameToAttr)

    val rowCount = 2
    val child = StatsTestPlan(
      outputList = tableColumns.map(nameToAttr),
      rowCount,
      // rowCount * (overhead + column size)
      size = Some(4 * (8 + 4)),
      attributeStats = AttributeMap(tableColumns.map(nameToColInfo)))

    val testAgg = Aggregate(
      groupingExpressions = attributes,
      aggregateExpressions = Seq(Alias(nameToAttr("key12"), "abc")()),
      child)

    val expectedColStats = Seq("abc" -> nameToColInfo("key12")._2)
    val expectedAttrStats = toAttributeMap(expectedColStats, testAgg)

    assert(testAgg.stats.attributeStats == expectedAttrStats)
  }

  test("set an upper bound if the product of ndv's of group-by columns is too large") {
    // Suppose table1 (key11 int, key12 int) has 4 records: (1, 10), (1, 20), (2, 30), (2, 40)
    checkAggStats(
      tableColumns = Seq("key11", "key12"),
      tableRowCount = 4,
      groupByColumns = Seq("key11", "key12"),
      // Use child's row count as an upper bound
      expectedOutputRowCount = 4)
  }

  test("data contains all combinations of distinct values of group-by columns.") {
    // Suppose table2 (key21 int, key22 int) has 6 records:
    // (1, 10), (1, 10), (1, 20), (2, 20), (2, 10), (2, 10)
    checkAggStats(
      tableColumns = Seq("key21", "key22"),
      tableRowCount = 6,
      groupByColumns = Seq("key21", "key22"),
      // Row count = product of ndv
      expectedOutputRowCount = nameToColInfo("key21")._2.distinctCount.get *
        nameToColInfo("key22")._2.distinctCount.get)
  }

  test("empty group-by column") {
    // Suppose table1 (key11 int, key12 int) has 4 records: (1, 10), (1, 20), (2, 30), (2, 40)
    checkAggStats(
      tableColumns = Seq("key11", "key12"),
      tableRowCount = 4,
      groupByColumns = Nil,
      expectedOutputRowCount = 1)
  }

  test("aggregate on empty table - with or without group-by column") {
    // Suppose table3 (key31 int) is an empty table
    // Return a single row without group-by column
    checkAggStats(
      tableColumns = Seq("key31"),
      tableRowCount = 0,
      groupByColumns = Nil,
      expectedOutputRowCount = 1)
    // Return empty result with group-by column
    checkAggStats(
      tableColumns = Seq("key31"),
      tableRowCount = 0,
      groupByColumns = Seq("key31"),
      expectedOutputRowCount = 0)
  }

  test("group-by column with only null value") {
    checkAggStats(
      tableColumns = Seq("key22", "key32"),
      tableRowCount = 6,
      groupByColumns = Seq("key22", "key32"),
      expectedOutputRowCount = nameToColInfo("key22")._2.distinctCount.get)
  }

  test("group-by column with null value") {
    checkAggStats(
      tableColumns = Seq("key21", "key33"),
      tableRowCount = 6,
      groupByColumns = Seq("key21", "key33"),
      expectedOutputRowCount = nameToColInfo("key21")._2.distinctCount.get *
        (nameToColInfo("key33")._2.distinctCount.get + 1))
  }

  test("non-cbo estimation") {
    val attributes = Seq("key12").map(nameToAttr)
    val child = StatsTestPlan(
      outputList = attributes,
      rowCount = 4,
      // rowCount * (overhead + column size)
      size = Some(4 * (8 + 4)),
      attributeStats = AttributeMap(Seq("key12").map(nameToColInfo)))

    withSQLConf(SQLConf.CBO_ENABLED.key -> "false") {
      val noGroupAgg = Aggregate(groupingExpressions = Nil,
        aggregateExpressions = Seq(Alias(Count(Literal(1)), "cnt")()), child)
      assert(noGroupAgg.stats ==
        // overhead + count result size
        Statistics(sizeInBytes = 8 + 8, rowCount = Some(1)))

      val hasGroupAgg = Aggregate(groupingExpressions = attributes,
        aggregateExpressions = attributes :+ Alias(Count(Literal(1)), "cnt")(), child)
      assert(hasGroupAgg.stats ==
        // From UnaryNode.computeStats, childSize * outputRowSize / childRowSize
        Statistics(sizeInBytes = 48 * (8 + 4 + 8) / (8 + 4)))
    }
  }

  test("PartialAggregate stats keep child rowCount and filter attributeStats to output") {
    val keyAttr = nameToAttr("key12")
    val droppedAttr = nameToAttr("key11")
    val child = StatsTestPlan(
      outputList = Seq(keyAttr, droppedAttr),
      rowCount = 10,
      size = Some(10 * (8 + 4 + 4)),
      attributeStats = AttributeMap(Seq("key12", "key11").map(nameToColInfo)))

    val cntExpr = Count(Literal(1)).toAggregateExpression().copy(mode = Partial)
    val bufAttr = cntExpr.aggregateFunction.aggBufferAttributes.head.newInstance()
    val pa = PartialAggregate(Seq(keyAttr), Seq(cntExpr), Seq(bufAttr), child)

    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      pa.invalidateStatsCache()
      val stats = pa.stats
      assert(stats.rowCount === Some(BigInt(10)))
      // Adding buffer columns must not inflate sizeInBytes above childStats.sizeInBytes.
      assert(stats.sizeInBytes === child.stats.sizeInBytes)
      assert(stats.attributeStats.contains(keyAttr))
      assert(!stats.attributeStats.contains(droppedAttr))

      // Over a compressed scan whose on-disk `sizeInBytes` is smaller than uncompressed
      // `getOutputSize`, dropping unused columns shrinks proportionally while adding buffers
      // never inflates above `childStats.sizeInBytes`.
      val compressedChild = StatsTestPlan(
        outputList = Seq(keyAttr, droppedAttr),
        rowCount = 500000,
        size = Some(BigInt(2L * 1024 * 1024)),
        attributeStats = AttributeMap(Seq("key12", "key11").map(nameToColInfo)))
      val dedupFull = PartialAggregate(
        compressedChild.output, Nil, Nil, compressedChild)
      assert(dedupFull.stats.sizeInBytes === BigInt(2L * 1024 * 1024))
      val dedupSubset = PartialAggregate(Seq(keyAttr), Nil, Nil, compressedChild)
      assert(dedupSubset.stats.sizeInBytes === BigInt(2L * 1024 * 1024) * (8 + 4) / (8 + 4 + 4))
      val compressedWithBuf = PartialAggregate(Seq(keyAttr), Seq(cntExpr), Seq(bufAttr),
        compressedChild)
      assert(compressedWithBuf.stats.sizeInBytes === BigInt(2L * 1024 * 1024))

      // Missing rowCount falls back cleanly to SizeInBytesOnly under CBO_ENABLED = true.
      val noRowCountChild = LocalRelation(keyAttr, droppedAttr)
      val noRowCountPa = PartialAggregate(Seq(keyAttr), Seq(cntExpr), Seq(bufAttr), noRowCountChild)
      assert(noRowCountPa.stats.rowCount.isEmpty)
      assert(noRowCountPa.stats.sizeInBytes ===
        SizeInBytesOnlyStatsPlanVisitor.visit(noRowCountPa).sizeInBytes)
    }

    withSQLConf(SQLConf.CBO_ENABLED.key -> "false") {
      pa.invalidateStatsCache()
      val stats = pa.stats
      assert(stats.rowCount.isEmpty)
      assert(stats.sizeInBytes === child.stats.sizeInBytes)

      // Narrower output (dropping a column with no extra buffer) shrinks sizeInBytes.
      val narrowPa = PartialAggregate(Seq(keyAttr), Nil, Nil, child)
      assert(narrowPa.stats.sizeInBytes === 160 * (8 + 4) / (8 + 4 + 4))
      assert(narrowPa.stats.sizeInBytes < child.stats.sizeInBytes)
    }

    // `resolved` rejects nullability mismatch and duplicate or colliding ExprIds while
    // `canonicalized` remains valid.
    val wrongNullBuf = AttributeReference("cnt", LongType, nullable = true)()
    assert(!PartialAggregate(Seq(keyAttr), Seq(cntExpr), Seq(wrongNullBuf), child).resolved)
    assert(pa.resolved)
    assert(pa.canonicalized == pa.canonicalized)
    val dupBufPa = PartialAggregate(
      Seq(keyAttr), Seq(cntExpr, cntExpr), Seq(bufAttr, bufAttr), child)
    assert(!dupBufPa.resolved)
    val longKey = AttributeReference("lk", LongType, nullable = false)()
    val longChild = LocalRelation(longKey)
    val collidingBufPa = PartialAggregate(Seq(longKey), Seq(cntExpr), Seq(longKey), longChild)
    assert(!collidingBufPa.resolved)
  }

  test("AggregateEstimation.estimateGroupReductionRatio preserves Filter/Join stats and " +
      "rejects AsOfJoin/UnionLoop Cartesian fallbacks") {
    val k = AttributeReference("k", IntegerType)()
    val v = AttributeReference("v", IntegerType)()
    val rk = AttributeReference("rk", IntegerType)()
    val rv = AttributeReference("rv", IntegerType)()

    val bigT = StatsTestPlan(
      outputList = Seq(k, v),
      rowCount = 1000000,
      attributeStats = AttributeMap(Seq(
        k -> ColumnStat(distinctCount = Some(1000000), min = Some(1), max = Some(1000000),
          nullCount = Some(100), avgLen = Some(4), maxLen = Some(4)),
        v -> ColumnStat(distinctCount = Some(100), min = Some(1), max = Some(100),
          nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)))))

    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      // 1. Filter IN narrows NDV from 1,000 to 2 (1,000 rows/key -> 2,000 filtered rows,
      //    ratio = 2 / 2,000 = 0.001 instead of stale 1,000 / 2,000 = 0.5).
      val multiRowPerKeyT = StatsTestPlan(
        outputList = Seq(k, v),
        rowCount = 1000000,
        attributeStats = AttributeMap(Seq(
          k -> ColumnStat(distinctCount = Some(1000), min = Some(1), max = Some(1000),
            nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
          v -> ColumnStat(distinctCount = Some(50), min = Some(1), max = Some(50),
            nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)))))
      val filteredIn = Filter(In(k, Seq(Literal(1), Literal(2))), multiRowPerKeyT)
      assert(AggregateEstimation.estimateGroupReductionRatio(filteredIn, Seq(k)) ===
        Some(2.0 / 2000.0))
      // Unconstrained column `v` retains its origin NDV (50) rather than linearly scaling down.
      assert(AggregateEstimation.estimateGroupReductionRatio(filteredIn, Seq(v)) ===
        Some(50.0 / 2000.0))

      // 2. Filter IS NOT NULL removes the +1 null group from NDV (1 null out of 100 rows leaves
      //    99 non-null rows with ndv = 10 and nullCount = 0, giving 10/99 instead of stale 11/99).
      val smallWithNulls = StatsTestPlan(
        outputList = Seq(k),
        rowCount = 100,
        attributeStats = AttributeMap(Seq(
          k -> ColumnStat(distinctCount = Some(10), min = Some(1), max = Some(10),
            nullCount = Some(1), avgLen = Some(4), maxLen = Some(4)))))
      val notNullPlan = Filter(IsNotNull(k), smallWithNulls)
      assert(AggregateEstimation.estimateGroupReductionRatio(smallWithNulls, Seq(k)) ===
        Some(11.0 / 100.0))
      assert(AggregateEstimation.estimateGroupReductionRatio(notNullPlan, Seq(k)) ===
        Some(10.0 / 99.0))

      // 3. Inner join key NDV narrowing: l.k (ndv=1,000,000) joined with r.rk (ndv=10) yields
      //    post-join ndv=10 on l.k, not stale 1,000,000.
      val smallR = StatsTestPlan(
        outputList = Seq(rk, rv),
        rowCount = 10000,
        attributeStats = AttributeMap(Seq(
          rk -> ColumnStat(distinctCount = Some(10), min = Some(1), max = Some(10),
            nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
          rv -> ColumnStat(distinctCount = Some(100), min = Some(1), max = Some(100),
            nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)))))
      val innerJoin = Join(bigT, smallR, Inner, Some(EqualTo(k, rk)), JoinHint.NONE)
      assert(AggregateEstimation.estimateGroupReductionRatio(innerJoin, Seq(k)) ===
        Some(10.0 / 10000.0))

      // 4. Outer join zero-match null-padding updates right side to all-null (statNdv = 1).
      val disjointR = StatsTestPlan(
        outputList = Seq(rk),
        rowCount = 100,
        attributeStats = AttributeMap(Seq(
          rk -> ColumnStat(distinctCount = Some(100), min = Some(2000000), max = Some(2000100),
            nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)))))
      val outerZeroMatch = Join(bigT, disjointR, LeftOuter, Some(EqualTo(k, rk)), JoinHint.NONE)
      assert(AggregateEstimation.estimateGroupReductionRatio(outerZeroMatch, Seq(rk)) ===
        Some(1.0 / 1000000.0))

      // 5. AsOfJoin and UnionLoop fall through to BasicStatsPlanVisitor.default (product of child
      //    rowCounts) and must be rejected as Cartesian fallbacks.
      val asOf = AsOfJoin(
        bigT, smallR, LessThanOrEqual(k, rk), None, Inner, None, AsOfJoinDirection("backward"))
      assert(AggregateEstimation.hasCartesianFallbackRowCount(asOf))
      assert(AggregateEstimation.estimateGroupReductionRatio(asOf, Seq(k)).isEmpty)

      val unionLoop = UnionLoop(1L, bigT, smallR, Seq(k.exprId, v.exprId))
      assert(AggregateEstimation.hasCartesianFallbackRowCount(unionLoop))
      assert(AggregateEstimation.estimateGroupReductionRatio(unionLoop, Seq(k)).isEmpty)
    }
  }

  test("AggregateEstimation Yao scaling, equivalent join keys, PartialAggregate, and injective") {
    val a = AttributeReference("a", IntegerType)()
    val b = AttributeReference("b", IntegerType)()
    val c = AttributeReference("c", IntegerType)()
    val x = AttributeReference("x", IntegerType)()
    val y = AttributeReference("y", IntegerType)()
    val s = AttributeReference("s", StringType)()

    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      // 1. Yao occupancy formula on unconstrained column `b` after selective filter on `a`:
      //    N0 = 10000, d0 = 500, sampleRows = 100 (1% filter on a):
      //    expected distinct values = -500 * expm1((10000/500) * log1p(-100/10000)) ~ 91.0.
      val t = StatsTestPlan(
        outputList = Seq(a, b, c),
        rowCount = 10000,
        attributeStats = AttributeMap(Seq(
          a -> ColumnStat(distinctCount = Some(100), min = Some(1), max = Some(100),
            nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
          b -> ColumnStat(distinctCount = Some(500), min = Some(1), max = Some(500),
            nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
          c -> ColumnStat(distinctCount = Some(10000), min = Some(1), max = Some(10000),
            nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)))))
      val filtered = Filter(EqualTo(a, Literal(1)), t)
      val yaoRatio = AggregateEstimation.estimateGroupReductionRatio(filtered, Seq(b)).get
      val expectedYao = (-500.0 * math.expm1(20.0 * math.log1p(-100.0 / 10000.0))) / 100.0
      assert(math.abs(yaoRatio - expectedYao) < 1e-6,
        s"expected Yao ratio $expectedYao, got $yaoRatio")
      // Yao produces a strictly tighter ratio than uncapped origin NDV (min(1, 500/100) = 1.0).
      assert(yaoRatio < 0.95 && yaoRatio > 0.85)

      // 2. Inner equi-join key equivalence: grouping by `(a, y)` vs `(x, y)` on `l JOIN r ON a = x`
      //    produces identical reduction ratios because `a` marks `x` as already counted on `r`.
      val lTab = StatsTestPlan(
        outputList = Seq(a, b),
        rowCount = 10000,
        attributeStats = AttributeMap(Seq(
          a -> ColumnStat(distinctCount = Some(100), min = Some(1), max = Some(100),
            nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
          b -> ColumnStat(distinctCount = Some(50), min = Some(1), max = Some(50),
            nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)))))
      val rTab = StatsTestPlan(
        outputList = Seq(x, y),
        rowCount = 10000,
        attributeStats = AttributeMap(Seq(
          x -> ColumnStat(distinctCount = Some(100), min = Some(1), max = Some(100),
            nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
          y -> ColumnStat(distinctCount = Some(40), min = Some(1), max = Some(40),
            nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)))))
      val eqJoin = Join(lTab, rTab, Inner, Some(EqualTo(a, x)), JoinHint.NONE)
      val ratioAY = AggregateEstimation.estimateGroupReductionRatio(eqJoin, Seq(a, y))
      val ratioXY = AggregateEstimation.estimateGroupReductionRatio(eqJoin, Seq(x, y))
      assert(ratioAY.isDefined && ratioAY === ratioXY,
        s"expected symmetric join-key ratio: (a, y)=$ratioAY vs (x, y)=$ratioXY")

      // 3. PartialAggregate traversal recovers origin NDV from child.
      val pa = PartialAggregate(Seq(a, b), Nil, Nil, lTab)
      assert(AggregateEstimation.estimateGroupReductionRatio(pa, Seq(a)) === Some(100.0 / 10000.0))

      // 4. estimateInjectiveReductionRatio distinguishes injective wrappers from transforms.
      val sTab = StatsTestPlan(
        outputList = Seq(c, s),
        rowCount = 1000,
        attributeStats = AttributeMap(Seq(
          c -> ColumnStat(distinctCount = Some(1000), min = Some(1), max = Some(1000),
            nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)),
          s -> ColumnStat(distinctCount = Some(1000), min = Some(1), max = Some(1000),
            nullCount = Some(0), avgLen = Some(4), maxLen = Some(4)))))
      val modAlias = Alias(Remainder(c, Literal(5)), "c_mod")()
      val padAlias = Alias(
        CharVarcharUtils.addPaddingForScan(
          s, CharType(4), CharVarcharReadMode.Padding, firstClassTypes = false),
        "s_pad")()
      val proj = Project(Seq(c, modAlias, padAlias), sTab)
      // Upper bound for `c % 5` is 1.0, but injective lower bound is None (non-injective).
      assert(AggregateEstimation.estimateGroupReductionRatio(proj, Seq(modAlias.toAttribute)) ===
        Some(1.0))
      assert(AggregateEstimation.estimateInjectiveReductionRatio(
        proj, Seq(modAlias.toAttribute)).isEmpty)
      // CHAR readSidePadding is injective, preserving the 1.0 uniqueness proof.
      assert(AggregateEstimation.estimateInjectiveReductionRatio(
        proj, Seq(padAlias.toAttribute)) === Some(1.0))
      // Bare unique column alongside non-injective transform still proves 1.0 uniqueness.
      assert(AggregateEstimation.estimateInjectiveReductionRatio(
        proj, Seq(c, modAlias.toAttribute)) === Some(1.0))
    }
  }

  private def checkAggStats(
      tableColumns: Seq[String],
      tableRowCount: BigInt,
      groupByColumns: Seq[String],
      expectedOutputRowCount: BigInt): Unit = {
    val attributes = groupByColumns.map(nameToAttr)
    // Construct an Aggregate for testing
    val testAgg = Aggregate(
      groupingExpressions = attributes,
      aggregateExpressions = attributes :+ Alias(Count(Literal(1)), "cnt")(),
      child = StatsTestPlan(
        outputList = tableColumns.map(nameToAttr),
        rowCount = tableRowCount,
        attributeStats = AttributeMap(tableColumns.map(nameToColInfo))))

    val expectedAttrStats = AttributeMap(groupByColumns.map(nameToColInfo))
    val expectedStats = Statistics(
      sizeInBytes = getOutputSize(testAgg.output, expectedOutputRowCount, expectedAttrStats),
      rowCount = Some(expectedOutputRowCount),
      attributeStats = expectedAttrStats)

    assert(testAgg.stats == expectedStats)
  }
}
