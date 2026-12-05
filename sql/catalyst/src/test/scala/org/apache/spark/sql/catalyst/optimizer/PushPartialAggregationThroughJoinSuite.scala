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

package org.apache.spark.sql.catalyst.optimizer

import org.apache.spark.sql.catalyst.analysis._
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.AggregateEstimation
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.catalyst.statsEstimation.{StatsEstimationTestBase, StatsTestPlan}
import org.apache.spark.sql.catalyst.util.{CharVarcharReadMode, CharVarcharUtils}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

class PushPartialAggregationThroughJoinSuite
  extends StatsEstimationTestBase with PlanTest {

  private def withPushConf(
      ratio: Double = 0.5,
      ansi: Boolean = true,
      broadcastThreshold: Long = -1L,
      extra: Seq[(String, String)] = Nil)(f: => Unit): Unit = {
    val pushConfs = if (ratio > 0.0) {
      Seq(
        SQLConf.PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN_ENABLED.key -> "true",
        SQLConf.PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN_MAX_REDUCTION_RATIO.key -> s"$ratio")
    } else {
      Seq(SQLConf.PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN_ENABLED.key -> "false")
    }
    withSQLConf(
      (Seq(
        SQLConf.CBO_ENABLED.key -> "true",
        SQLConf.EXCHANGE_REUSE_ENABLED.key -> "true",
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> s"$broadcastThreshold",
        SQLConf.ANSI_ENABLED.key -> s"$ansi") ++ pushConfs ++ extra): _*)(f)
  }

  private def applyPushRules(plan: LogicalPlan): LogicalPlan =
    PushPartialDeduplicationThroughJoin(PushPartialAggregationThroughJoin(plan))

  private def colStat(ndv: BigInt, nulls: BigInt = 0, maxVal: Option[BigInt] = None): ColumnStat =
    ColumnStat(
      distinctCount = Some(ndv), min = Some(1), max = Some(maxVal.getOrElse(ndv)),
      nullCount = Some(nulls), avgLen = Some(4), maxLen = Some(4))

  private def statsPlan(
      rows: BigInt,
      sizePerRow: Int,
      cols: (Attribute, Option[ColumnStat])*): StatsTestPlan = {
    StatsTestPlan(
      outputList = cols.map(_._1),
      rowCount = rows,
      size = Some(rows * sizePerRow),
      attributeStats = AttributeMap(cols.collect { case (a, Some(s)) => a -> s }))
  }

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches =
      Batch("Subqueries", Once,
        EliminateSubqueryAliases) ::
      Batch("Operator Optimization", FixedPoint(100),
        PullOutGroupingExpressions,
        ColumnPruning,
        CollapseProject,
        PushDownPredicates,
        PushPredicateThroughNonJoin,
        PushPredicateThroughJoin,
        RemoveNoopOperators) ::
      Batch("Decimal Optimizations", FixedPoint(10),
        DecimalAggregates) ::
      Batch("Partial Aggregation Optimization", Once,
        PushPartialAggregationThroughJoin,
        PushPartialDeduplicationThroughJoin) :: Nil
  }

  private val rowCount = BigInt(1000)
  private val attrA = attr("a")
  private val attrB = attr("b")
  private val attrC = attr("c")
  private val attrX = attr("x")
  private val attrY = attr("y")
  private val attrZ = attr("z")
  private val uniqueAttrP = attr("p")

  private val testRelation1 = statsPlan(rowCount, 12,
    attrA -> Some(colStat(10, maxVal = Some(100))),
    attrB -> Some(colStat(100)),
    attrC -> Some(colStat(1000)))
  private val testRelation2 = statsPlan(rowCount, 12,
    attrX -> Some(colStat(10, maxVal = Some(100))),
    attrY -> Some(colStat(100)),
    attrZ -> Some(colStat(1000, nulls = 4)))
  private val testRelationUnique = statsPlan(rowCount, 8,
    uniqueAttrP -> Some(colStat(rowCount)))

  private def partialAggs(plan: LogicalPlan): Seq[PartialAggregate] =
    plan.collect { case pa: PartialAggregate => pa }

  private def mergeAggs(plan: LogicalPlan): Seq[Aggregate] =
    plan.collect {
      case a: Aggregate if a.aggregateExpressions.exists(_.exists(_.isInstanceOf[MergeBuffer])) => a
    }

  private def assertValidOptimized(orig: LogicalPlan, opt: LogicalPlan): Unit =
    assert(LogicalPlanIntegrity.validateOptimizedPlan(orig, opt, lightweight = false).isEmpty)

  test("Push down single-sided sum, count, avg, min, max, first, last") {
    Seq(true, false).foreach { ansi =>
      withPushConf(ansi = ansi) {
        // Right side `testRelationUnique` has unique key `p` (ratio 1.0 > 0.5) so only left pushes.
        val q = testRelation1
          .join(testRelationUnique, joinType = Inner, condition = Some($"a" === $"p"))
          .groupBy($"p")(
            sum($"c").as("s"), count($"c").as("cnt"), avg($"c").as("a"),
            min($"c").as("mn"), max($"c").as("mx"), first($"c").as("f"), last($"c").as("l"))
          .analyze

        val opt = Optimize.execute(q)
        val pas = partialAggs(opt)
        assert(pas.size === 1 && mergeAggs(opt).size === 1)
        assert(pas.head.groupingExpressions.map(_.name) === Seq("a"))
        assert(pas.head.aggregateExpressions.size === 7)
        // ANSI integral Sum uses DeferredIntegralSum; non-ANSI uses plain Sum.
        assert(pas.head.aggregateExpressions.exists(
          _.aggregateFunction.isInstanceOf[DeferredIntegralSum]) === ansi)
        assertValidOptimized(q, opt)
      }
    }
  }

  test("Push down opposite non-agg side only (Q24a/b pattern) and dual-sided with multiplicity") {
    Seq(true, false).foreach { ansi =>
      withPushConf(ansi = ansi) {
        // Left side has high cardinality (`c` NDV=1000 -> ratio 1.0 > 0.5),
        // right side (`x` NDV=10, `y` NDV=100 -> ratio 0.316 <= 0.5) shrinks.
        val oppositeQ = testRelation1
          .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
          .groupBy($"c", $"y")(
            sum($"b").as("s"), count($"b").as("cnt"), avg($"b").as("av"), min($"b").as("mn"))
          .analyze

        val optOpposite = Optimize.execute(oppositeQ)
        val joinOpposite = optOpposite.collectFirst { case j: Join => j }.get
        assert(!joinOpposite.left.isInstanceOf[PartialAggregate])
        assert(joinOpposite.right.isInstanceOf[PartialAggregate])
        val rightPa = joinOpposite.right.asInstanceOf[PartialAggregate]
        assert(rightPa.aggregateExpressions.size === 1)
        assert(rightPa.aggregateExpressions.head.aggregateFunction.isInstanceOf[Count])
        // Min stays unrewritten (idempotent for m >= 1); Sum/Count/Avg use MergeBuffer.
        assert(mergeAggs(optOpposite).head.aggregateExpressions.exists(_.exists {
          case AggregateExpression(_: Min, Complete, _, _, _) => true
          case _ => false
        }))
        assertValidOptimized(oppositeQ, optOpposite)

        // Both sides shrink AND have aggregates from both sides (dual-sided pushdown).
        val dualQ = testRelation1
          .join(testRelation2, joinType = Inner, condition = Some($"a" === $"x"))
          .groupBy($"b", $"y")(sum($"c").as("s1"), sum($"z").as("s2"), count(1).as("cnt"))
          .analyze

        val optDual = Optimize.execute(dualQ)
        val joinDual = optDual.collectFirst { case j: Join => j }.get
        assert(joinDual.left.isInstanceOf[PartialAggregate])
        assert(joinDual.right.isInstanceOf[PartialAggregate])
        val mergeBuffers = mergeAggs(optDual).head.aggregateExpressions.flatMap(_.collect {
          case mb: MergeBuffer => mb
        })
        assert(mergeBuffers.size === 3)
        // Both sides emit multiplicity partial_count(1) and all 3 buffers are scaled by them.
        assert(joinDual.left.asInstanceOf[PartialAggregate].aggregateExpressions
          .exists(_.aggregateFunction.isInstanceOf[Count]))
        assert(joinDual.right.asInstanceOf[PartialAggregate].aggregateExpressions
          .exists(_.aggregateFunction.isInstanceOf[Count]))
        // MergeBuffer forwards defaultResult (Some(0L) for Count, None for Sum).
        assert(mergeBuffers.exists(mb =>
          mb.aggFunc.isInstanceOf[Count] && mb.defaultResult == Some(Literal(0L))))
        assert(mergeBuffers.exists(mb =>
          !mb.aggFunc.isInstanceOf[Count] && mb.defaultResult.isEmpty))
        assertValidOptimized(dualQ, optDual)
      }
    }
  }

  test("Push down decimal SUM/AVG and global (ungrouped) aggregates under ANSI and non-ANSI") {
    Seq(true, false).foreach { ansi =>
      Seq(7, 17).foreach { precision =>
        withPushConf(ansi = ansi) {
          val a = AttributeReference("a", IntegerType)()
          val b = AttributeReference("b", IntegerType)()
          val c = AttributeReference("c", DecimalType(precision, 2))()
          val x = AttributeReference("x", IntegerType)()
          val y = AttributeReference("y", IntegerType)()
          val rel1 = statsPlan(rowCount, 16,
            a -> Some(colStat(10)), b -> Some(colStat(100)), c -> None)
          val rel2 = statsPlan(rowCount, 16, x -> Some(colStat(10)), y -> Some(colStat(10)))
          val q = rel1.join(rel2, Inner, Some(a === x))
            .groupBy(y)(sum(c).as("s"), avg(c).as("a")).analyze
          val opt = Optimize.execute(q)
          assert(partialAggs(opt).size === 2 && mergeAggs(opt).size === 1)
          assertValidOptimized(q, opt)
        }
      }

      withPushConf(ansi = ansi) {
        val globalQ = testRelation1
          .join(testRelation2, Inner, Some($"a" === $"x"))
          .groupBy()(
            sum($"c").as("s"), count($"c").as("cnt"), count(1).as("cnt1"), avg($"c").as("a"))
          .analyze
        val opt = Optimize.execute(globalQ)
        assert(partialAggs(opt).size === 2 && mergeAggs(opt).size === 1)
        assert(mergeAggs(opt).head.groupingExpressions.isEmpty)
        val cntOutputs = opt.output.filter(_.name.startsWith("cnt"))
        assert(cntOutputs.size === 2 && cntOutputs.forall(!_.nullable))
        assertValidOptimized(globalQ, opt)
      }
    }
  }

  test("Reject cross-side aggregates and cross-side GROUP BY") {
    // 1. Cross-side aggregate (safe expression so crossSideAggs.nonEmpty is the sole guard).
    Seq(true, false).foreach { ansi =>
      withPushConf(ratio = 1.0, ansi = ansi) {
        val q = testRelation1.join(testRelation2, Inner, Some($"a" === $"x"))
          .groupBy($"b")(sum(Coalesce(Seq($"c", $"z"))).as("s_cross")).analyze
        val opt = Optimize.execute(q)
        assert(partialAggs(opt).isEmpty && mergeAggs(opt).isEmpty)
      }
    }

    // 2. Cross-side GROUP BY (`a + p` -> remainingProjectList.nonEmpty bail-out).
    withPushConf(ratio = 1.0) {
      val q = testRelation1.join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"a" + $"p")(($"a" + $"p").as("key"), count(1).as("cnt")).analyze
      val opt = Optimize.execute(q)
      assert(partialAggs(opt).isEmpty && mergeAggs(opt).isEmpty)
    }
  }

  test("Push down SUM(CASE WHEN ...) but reject unsafe CASE WHEN THEN 1/0 or raise_error") {
    withPushConf() {
      def optAgg(aggExpr: NamedExpression): LogicalPlan = {
        val q = testRelation1.join(testRelationUnique, Inner, Some($"a" === $"p"))
          .groupBy($"p")(aggExpr).analyze
        Optimize.execute(q)
      }
      val ansiDiv0 = Divide(Literal(1), Literal(0), NumericEvalContext(EvalMode.ANSI))

      assert(partialAggs(optAgg(
        sum(CaseWhen(Seq(($"c" > 0, $"c")), Some(Literal(0)))).as("s"))).size === 1)
      assert(partialAggs(optAgg(
        sum(CaseWhen(Seq(($"b" === 1, ansiDiv0)), Some($"c"))).as("s"))).isEmpty)
      assert(partialAggs(optAgg(
        sum(If($"b" === 1, RaiseError(Literal("boom")), $"c")).as("s"))).isEmpty)
      // Zero-ref throwing aggregates stay strictly above the join (never pushed into
      // PartialAggregate, which only emits `partial_count(1)`).
      Seq(count(RaiseError(Literal("boom"))).as("cnt"), sum(ansiDiv0).as("s")).foreach { expr =>
        val opt = optAgg(expr)
        val pas = partialAggs(opt)
        assert(pas.size === 1)
        assert(!pas.head.exists(_.expressions.exists(_.exists {
          case _: RaiseError | _: Divide => true
          case _ => false
        })))
      }
    }
  }

  test("Non-pushed side unsafe projection stays above join on either side without blocking push") {
    withPushConf() {
      // Exercise both right-unpushed and left-unpushed join orientations symmetrically.
      Seq(false, true).foreach { unsafeOnLeft =>
        val joined = if (unsafeOnLeft) {
          testRelation2.join(testRelation1, Inner, Some($"x" === $"a"))
        } else {
          testRelation1.join(testRelation2, Inner, Some($"a" === $"x"))
        }
        val q = joined
          .select($"c", Divide($"z", $"y", NumericEvalContext(EvalMode.ANSI)).as("zy"))
          .groupBy($"zy")(sum($"c").as("s"))
          .analyze
        val opt = Optimize.execute(q)
        val joinNode = opt.collectFirst { case j: Join => j }.get
        assert(joinNode.left.isInstanceOf[PartialAggregate] === !unsafeOnLeft)
        assert(joinNode.right.isInstanceOf[PartialAggregate] === unsafeOnLeft)
        assert(!joinNode.exists(_.expressions.exists(_.exists(_.isInstanceOf[Divide]))))
        assertValidOptimized(q, opt)
      }
    }
  }

  test("Per-side isAlreadyReduced skips unique/renamed Aggregate side without blocking other") {
    // Run at ratio = 1.0 so `isAlreadyReduced` (not CBO ratio 1.0 > 0.5) is what rejects
    // `renamedAgg` and the grouping-key-dropping Aggregate below.
    withPushConf(ratio = 1.0) {
      val renamedAgg = testRelation1.groupBy($"a")($"a", sum($"c").as("sc"))
        .select($"a".as("a2"), $"sc")

      // 1. Renamed Aggregate joined with globally-unique right side: neither side pushes even at
      //    ratio = 1.0 (both skipped by `isAlreadyReduced`, not CBO).
      val qUniqueRight = renamedAgg.join(Distinct(testRelationUnique), Inner, Some($"a2" === $"p"))
        .groupBy($"a2")(sum($"sc").as("total")).analyze
      assert(partialAggs(Optimize.execute(qUniqueRight)).isEmpty)

      // 2. Renamed Aggregate joined with high-duplication right side: left skipped, right pushes.
      val qDupRight = renamedAgg.join(testRelation2, Inner, Some($"a2" === $"x"))
        .groupBy($"a2")(sum($"sc").as("total")).analyze
      val optDupRight = Optimize.execute(qDupRight)
      val joinDupRight = optDupRight.collectFirst { case j: Join => j }.get
      assert(!joinDupRight.left.isInstanceOf[PartialAggregate])
      assert(joinDupRight.right.isInstanceOf[PartialAggregate])
      assertValidOptimized(qDupRight, optDupRight)

      // 3. Aggregate that drops a grouping key (`distinctKeys` is empty, low CBO ratio) is still
      //    rejected by `isAlreadyReduced`'s `case _: Aggregate => true` branch.
      val droppedKeyAgg = testRelation1.groupBy($"a", $"b")($"a", sum($"c").as("sc"))
      val qDroppedKey = droppedKeyAgg
        .join(Distinct(testRelationUnique), Inner, Some($"a" === $"p"))
        .groupBy($"p")(sum($"sc").as("total")).analyze
      assert(partialAggs(Optimize.execute(qDroppedKey)).isEmpty)

      // 4. Large unaggregated fact joined with distinct/projected dimension (even at ratio 1.0):
      //    fact (left) pushes while already-unique dimension (right) is NOT wrapped.
      val distinctDim = Distinct(testRelation2.select($"x")).select($"x".as("x2"))
      val qFactDistinct = testRelation1.join(distinctDim, Inner, Some($"a" === $"x2"))
        .groupBy($"x2")(sum($"c").as("total")).analyze
      val optFactDistinct = Optimize.execute(qFactDistinct)
      val joinFactDistinct = optFactDistinct.collectFirst { case j: Join => j }.get
      assert(joinFactDistinct.left.isInstanceOf[PartialAggregate])
      assert(!joinFactDistinct.right.isInstanceOf[PartialAggregate])
      assertValidOptimized(qFactDistinct, optFactDistinct)

      // 5. Left distinctKeys = {a, b}, joined on (a, b), outer GROUP BY a:
      //    isAlreadyReduced checks sideKeys ++ sideGroupingExps ({a, b}), not just outer {a}.
      val distinctAB = Distinct(testRelation1.select($"a", $"b")).select($"a", $"b")
      val qCompositeKey = distinctAB
        .join(testRelation2, Inner, Some($"a" === $"x" && $"b" === $"y"))
        .groupBy($"a")(sum($"z").as("sz")).analyze
      val joinComposite = Optimize.execute(qCompositeKey).collectFirst { case j: Join => j }.get
      assert(!joinComposite.left.isInstanceOf[PartialAggregate])
      assert(joinComposite.right.isInstanceOf[PartialAggregate])
    }
  }

  test("Do not push down streaming join or non-deterministic join/grouping expressions") {
    withPushConf() {
      val streamingRight = LocalRelation(testRelation2.output, isStreaming = true)
      val streamingQuery = testRelation1.join(streamingRight, Inner, Some($"a" === $"x"))
        .groupBy($"y")(sum($"c").as("s")).analyze
      assert(partialAggs(Optimize.execute(streamingQuery)).isEmpty)

      // Use benefitRatio = 1.0 so the non-deterministic guard (not CBO ratio) decides pushdown.
      withPushConf(ratio = 1.0) {
        val detDistinct = Aggregate(
          Seq(attrB), Seq(attrB),
          Join(testRelation1, testRelation2, Inner, Some(attrA === attrX), JoinHint.NONE))
        assert(partialAggs(PushPartialAggregationThroughJoin(detDistinct)).size === 2)

        val nonDetDistinct = Aggregate(
          Seq(attrB), Seq(attrB),
          Join(testRelation1, testRelation2, Inner,
            Some((attrA === attrX) && (Rand(1L) > 0.5)), JoinHint.NONE))
        assert(partialAggs(PushPartialAggregationThroughJoin(nonDetDistinct)).isEmpty)

        val nonDetGroup = Aggregate(
          Seq(MonotonicallyIncreasingID()), Seq(Alias(Literal(1), "c")()),
          Join(testRelation1, testRelation2, Inner, Some(attrA === attrX), JoinHint.NONE))
        assert(partialAggs(PushPartialAggregationThroughJoin(nonDetGroup)).isEmpty)
      }
    }
  }

  test("Push down distinct-only aggregate through joins (skipping empty-output cross side)") {
    withPushConf() {
      Seq(Inner, LeftOuter, RightOuter, FullOuter, Cross).foreach { joinType =>
        val cond = if (joinType == Cross) None else Some($"a" === $"x")
        val q = testRelation1.join(testRelation2, joinType, cond)
          .groupBy($"b", $"y")($"b", $"y").analyze
        val opt = Optimize.execute(q)
        val pas = partialAggs(opt)
        assert(pas.size === 2 && pas.forall(_.aggregateExpressions.isEmpty))
        assertValidOptimized(q, opt)
      }

      // Cross join where right side output is pruned to empty: only left side is deduplicated.
      val crossEmptyRight = testRelation1.join(testRelation2, Cross, None)
        .groupBy($"b")($"b").analyze
      val joinNode = Optimize.execute(crossEmptyRight).collectFirst { case j: Join => j }.get
      assert(joinNode.left.isInstanceOf[PartialAggregate])
      assert(!joinNode.right.isInstanceOf[PartialAggregate])
    }
  }

  test("isShuffleOrExpandingJoin broadcast threshold boundaries (<= 2x skipped, > 2x pushed)") {
    withPushConf(broadcastThreshold = 10L * 1024 * 1024) {
      val fact = statsPlan(1000, 12,
        attr("fa") -> Some(colStat(10)),
        attr("fb") -> Some(colStat(100)),
        attr("fc") -> Some(colStat(1000)))
      def runDim(dim: LogicalPlan, keyName: String): LogicalPlan = {
        val q = fact.join(dim, Inner, Some($"fa" === UnresolvedAttribute(keyName)))
          .groupBy(UnresolvedAttribute(keyName))(sum($"fc").as("s")).analyze
        Optimize.execute(q)
      }

      // 1. 1:1 (10 rows, NDV=10 -> 1000 <= 2000): skipped under broadcast, pushed when disabled.
      val dim1x = statsPlan(10, 12, attr("k1") -> Some(colStat(10)))
      assert(partialAggs(runDim(dim1x, "k1")).isEmpty)
      withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1") {
        assert(partialAggs(runDim(dim1x, "k1")).size === 1)
      }
      // 2. Exact 2x boundary (20 rows -> 2000 <= 2000): skipped.
      assert(partialAggs(runDim(statsPlan(20, 12, attr("k2") -> Some(colStat(10))), "k2")).isEmpty)
      // 3. Expanding > 2x (30 rows -> 3000 > 2000): pushed.
      assert(partialAggs(runDim(statsPlan(30, 12, attr("k3") -> Some(colStat(10))), "k3")).nonEmpty)
      // 4. Broadcastable join with missing rowCount stats (LocalRelation): skipped.
      assert(partialAggs(runDim(LocalRelation($"kx".int), "kx")).isEmpty)
    }
  }

  test("Zero-ref COUNT(*) multiplies emitted mults and DeduplicateRelations renews ExprIds") {
    withPushConf() {
      val q = testRelation1.join(testRelation2, Inner, Some($"a" === $"x"))
        .groupBy($"b")(count(1).as("cnt"), sum($"c").as("s")).analyze
      val opt = Optimize.execute(q)
      val joinNode = opt.collectFirst { case j: Join => j }.get
      val leftPa = joinNode.left.asInstanceOf[PartialAggregate]
      val rightPa = joinNode.right.asInstanceOf[PartialAggregate]
      val countMb = mergeAggs(opt).head.aggregateExpressions.flatMap(_.collect {
        case mb @ MergeBuffer(_: Count, _, _, _) => mb
      }).head
      assert(!countMb.fromSingleRow && countMb.bufferInputs.size === 1 && countMb.mults.size === 1)
      val Seq(leftMult: Attribute) = countMb.bufferInputs
      val Seq(rightMult: Attribute) = countMb.mults
      assert(leftPa.bufferAttributes.contains(leftMult))
      assert(rightPa.bufferAttributes.contains(rightMult))
      assert(countMb.toString.contains("mult=["))

      // DeduplicateRelations must renew PartialAggregate.bufferAttributes on cloned plans.
      val cloned = DeduplicateRelations.deduplicateRight(opt, opt)
      val origBufIds = partialAggs(opt).flatMap(_.bufferAttributes.map(_.exprId)).toSet
      val clonedBufIds = partialAggs(cloned).flatMap(_.bufferAttributes.map(_.exprId)).toSet
      assert(origBufIds.nonEmpty && origBufIds.intersect(clonedBufIds).isEmpty)
      // The clone must also still be a well-formed, resolved plan, not merely have fresh IDs.
      assert(cloned.resolved)
      assertValidOptimized(opt, cloned)
    }
  }

  test("CBO benefit check: single-reference deterministic alias is resolved back to the" +
      " underlying column") {
    withPushConf() {
      // Single-reference deterministic alias (mirrors CHAR read-side padding): ratio 0.316 <= 0.5.
      val castQ = testRelation1.select($"a", $"c", $"b".cast(LongType).as("b2"))
        .join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"b2")(sum($"c").as("s")).analyze
      assert(partialAggs(Optimize.execute(castQ)).size === 1)

      // Both a column `s` and a deterministic alias `Upper(s)` over it resolve to the same
      // underlying attribute: NDV must be deduplicated by (origin, attr.exprId) so the group
      // count stays `d` (= 100, ratio 0.1 <= 0.5) rather than inflating to `d * d^0.5` (= 1000).
      val sAttr = AttributeReference("s", StringType)()
      val vAttr = attr("v")
      val pStr = AttributeReference("p", StringType)()
      val base = statsPlan(1000, 16, sAttr -> Some(colStat(100)), vAttr -> None)
      val uniqStr = statsPlan(100, 16, pStr -> Some(colStat(100)))
      val proj = Project(Seq(sAttr, vAttr, Alias(Upper(sAttr), "s_upper")()), base)
      val sUpper = proj.output(2)
      val dupOriginQ = Aggregate(
        Seq(sUpper), Seq(sUpper, Alias(sum(vAttr), "sv")()),
        proj.join(uniqStr, Inner, Some(sAttr === pStr)))
      assert(partialAggs(PushPartialAggregationThroughJoin(dupOriginQ)).size === 1)
    }
  }

  test("CBO benefit check: Q24a correlated composite keys and non-leaf unpushed child extract") {
    withPushConf() {
      // Q24a correlated composite keys on same leaf: 10000 * 212^0.5 * 51^0.25 / 4.75M = 0.082.
      val customerAddress = statsPlan(4750000, 32,
        attr("ca_zip") -> Some(colStat(10000)),
        attr("ca_country") -> Some(colStat(212)),
        attr("ca_state") -> Some(colStat(51)))
      val factUnique = statsPlan(10000000, 32,
        attr("f_zip") -> Some(colStat(10000)),
        attr("f_country") -> Some(colStat(212)),
        attr("f_v") -> Some(colStat(10000000)))
      val q24Cond = Some($"f_zip" === $"ca_zip" && $"f_country" === $"ca_country")
      val q24Like = factUnique.join(customerAddress, Inner, q24Cond)
        .groupBy($"f_v", $"ca_state")(sum($"f_v").as("netpaid")).analyze
      val optQ24 = Optimize.execute(q24Like)
      val joinQ24 = optQ24.collectFirst { case j: Join => j }.get
      assert(!joinQ24.left.isInstanceOf[PartialAggregate])
      assert(joinQ24.right.isInstanceOf[PartialAggregate])
      assertValidOptimized(q24Like, optQ24)

      // Non-leaf unpushed aggregate child (`f_v + 1`) is encapsulated directly in MergeBuffer
      // with `fromSingleRow = true` and `mults` (no synthetic `_merged_buf` / `_single_row_input`
      // projections leaked into the logical plan).
      val qNonLeaf = factUnique.join(customerAddress, Inner, q24Cond)
        .groupBy($"f_v", $"ca_state")(sum($"f_v" + 1).as("netpaid")).analyze
      val optNonLeaf = Optimize.execute(qNonLeaf)
      val mb = mergeAggs(optNonLeaf).head.aggregateExpressions.flatMap(_.collect {
        case m: MergeBuffer => m
      }).head
      assert(mb.fromSingleRow && mb.mults.size === 1)
      assert(!optNonLeaf.exists {
        case Project(pl, _) => pl.exists(ne =>
          ne.name.startsWith("_merged_buf") || ne.name.startsWith("_single_row_input"))
        case _ => false
      }, s"Unexpected synthetic buffer projection in plan:\n$optNonLeaf")
    }
  }

  test("CBO benefit check: 3-way join estimates combined stats on unsplit inner join and recurses" +
      " on inner equi-join") {
    // 1. Unsplit inner FullOuter join: `(a, b)` combine via same-origin backoff (`100 * 10^0.5 ~=
    //    316.2`) and multiply independently by `y` (100) from `testRelation2` -> ratio ~= 0.316
    //    (rejected at 0.2, pushed as 1 subtree PartialAggregate at 0.4).
    val threeWayOuterInner = testRelation1.join(testRelation2, FullOuter, Some($"a" === $"x"))
      .join(testRelationUnique, Inner, Some($"a" === $"p"))
      .groupBy($"b", $"y")(sum($"c").as("s")).analyze
    withPushConf(ratio = 0.2) {
      assert(partialAggs(Optimize.execute(threeWayOuterInner)).isEmpty)
    }
    withPushConf(ratio = 0.4) {
      val optOuter = Optimize.execute(threeWayOuterInner)
      assert(partialAggs(optOuter).size === 1)
      assertValidOptimized(threeWayOuterInner, optOuter)
    }

    // 2. Pure 3-way Inner Equi-Join: N-way pushdown descends through the inner join and pushes
    //    BOTH reducible leaves (`testRelation1` and `testRelation2`, each ratio 0.316 <= 0.4)
    //    directly before the inner join.
    val threeWayInner = testRelation1.join(testRelation2, Inner, Some($"a" === $"x"))
      .join(testRelationUnique, Inner, Some($"a" === $"p"))
      .groupBy($"b", $"y")(sum($"c").as("s")).analyze
    withPushConf(ratio = 0.2) {
      assert(partialAggs(Optimize.execute(threeWayInner)).isEmpty)
    }
    withPushConf(ratio = 0.4) {
      val optInner = Optimize.execute(threeWayInner)
      assert(partialAggs(optInner).size === 2)
      assertValidOptimized(threeWayInner, optInner)
      // Once-batch idempotence on a 3-way tree with pushed leaves below an inner join.
      comparePlans(applyPushRules(optInner), optInner)
    }
  }

  test("useHashAggregation = false skips pushdown to avoid SortAggregateExec fallback") {
    withPushConf() {
      val threeWay = testRelation1.join(testRelation2, Inner, Some($"a" === $"x"))
        .join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"p")(sum($"c").as("s")).analyze
      withSQLConf(SQLConf.USE_HASH_AGG.key -> "false") {
        assert(partialAggs(Optimize.execute(threeWay)).isEmpty)
      }
    }
  }

  test("PropagateEmptyRelation folds PartialAggregate over an empty relation") {
    val emptyRel = LocalRelation($"a".int)
    assert(PropagateEmptyRelation(PartialAggregate(emptyRel.output, Nil, Nil, emptyRel))
      .isInstanceOf[LocalRelation])
  }

  test("ANSI overflow-free arithmetic pushes down while overflowing expressions are rejected") {
    val kAttr = attr("k")
    val qtyAttr = AttributeReference("qty", IntegerType)()
    val d7Attr = AttributeReference("d7", DecimalType(7, 2))()
    val d10Attr = AttributeReference("d10", DecimalType(10, 2))()
    val d18Attr = AttributeReference("d18", DecimalType(18, 2))()
    val d20s0Attr = AttributeReference("d20s0", DecimalType(20, 0))()
    val d20s2Attr = AttributeReference("d20s2", DecimalType(20, 2))()
    val d20s10Attr = AttributeReference("d20s10", DecimalType(20, 10))()
    val d26s10Attr = AttributeReference("d26s10", DecimalType(26, 10))()
    val d38s0Attr = AttributeReference("d38s0", DecimalType(38, 0))()
    val d38s2Attr = AttributeReference("d38s2", DecimalType(38, 2))()
    val d38s38Attr = AttributeReference("d38s38", DecimalType(38, 38))()
    val dblAttr = AttributeReference("dbl", DoubleType)()
    val fact = statsPlan(rowCount, 64,
      (kAttr -> Some(colStat(10))) +:
        Seq(qtyAttr, d7Attr, d10Attr, d18Attr, d20s0Attr, d20s2Attr, d20s10Attr,
          d26s10Attr, d38s0Attr, d38s2Attr, d38s38Attr, dblAttr).map(_ -> None): _*)
    val ansiLoss = NumericEvalContext(EvalMode.ANSI, allowDecimalPrecisionLoss = true)
    val ansiNoLoss = NumericEvalContext(EvalMode.ANSI, allowDecimalPrecisionLoss = false)

    def planFor(expr: Expression): LogicalPlan = {
      Optimize.execute(fact.join(testRelationUnique, Inner, Some(kAttr === uniqueAttrP))
        .groupBy(uniqueAttrP)(sum(expr).as("s")).analyze)
    }

    withPushConf() {
      val dec0 = Literal.create(Decimal(0, 1, 0), DecimalType(1, 0))
      val dec1 = Literal.create(Decimal(1, 1, 0), DecimalType(1, 0))
      val dec2 = Literal.create(Decimal(2, 1, 0), DecimalType(1, 0))
      val decHalf = Literal.create(Decimal(5, 1, 1), DecimalType(1, 1))
      val decTiny = Literal.create(Decimal(1, 2, 2), DecimalType(2, 2))

      // Provably overflow-free under ANSI mode: must push.
      Seq(
        Multiply(Cast(qtyAttr, DecimalType(10, 0), evalMode = EvalMode.ANSI), d7Attr, ansiLoss),
        Subtract(d7Attr, d7Attr, ansiLoss),
        Add(d7Attr, d7Attr, ansiLoss),
        Divide(d10Attr, dec2, ansiLoss),
        Divide(d7Attr, decHalf, ansiLoss),
        Multiply(d20s10Attr, d20s10Attr, ansiLoss),
        Add(d38s38Attr, d38s38Attr, ansiLoss),
        Divide(dblAttr, Literal(2.0), ansiLoss),
        UnscaledValue(d18Attr)
      ).foreach { expr =>
        assert(partialAggs(planFor(expr)).size === 1, s"Expected pushdown for $expr")
      }

      // Can overflow or divide by zero under ANSI mode: must NOT push.
      Seq(
        Add(d38s0Attr, d38s0Attr, ansiLoss),
        Subtract(d38s0Attr, d38s0Attr, ansiLoss),
        Add(d38s38Attr, d38s38Attr, ansiNoLoss),
        Multiply(d20s0Attr, d20s0Attr, ansiLoss),
        Multiply(d20s2Attr, d20s2Attr, ansiLoss),
        // Exact +1 rounding-carry boundary: outInt = 32 == i1 + i2 (16 + 16), outS = 6 < 20.
        Multiply(d26s10Attr, d26s10Attr, ansiLoss),
        Divide(d38s2Attr, dec1, ansiLoss),
        Divide(d38s0Attr, decTiny, ansiLoss),
        Divide(d10Attr, dec0, ansiLoss),
        Divide(d10Attr, d7Attr, ansiLoss),
        Divide(dblAttr, Literal(0.0), ansiLoss),
        Divide(dblAttr, Literal(-0.0), ansiLoss),
        Multiply(qtyAttr, qtyAttr, ansiLoss),
        UnscaledValue(d20s2Attr)
      ).foreach { expr =>
        assert(partialAggs(planFor(expr)).isEmpty, s"Expected no pushdown for $expr")
      }

      // Negative-scale decimal UnscaledValue must NOT push.
      withSQLConf(SQLConf.LEGACY_ALLOW_NEGATIVE_SCALE_OF_DECIMAL_ENABLED.key -> "true") {
        val negScale = AttributeReference("neg", DecimalType(3, -2))()
        val negFact = statsPlan(rowCount, 64, kAttr -> Some(colStat(10)), negScale -> None)
        val negPlan = Optimize.execute(
          negFact.join(testRelationUnique, Inner, Some(kAttr === uniqueAttrP))
            .groupBy(uniqueAttrP)(sum(UnscaledValue(negScale)).as("s")).analyze)
        assert(partialAggs(negPlan).isEmpty)
      }
    }
  }

  test("Once batch idempotence on nested Aggregate -> Join under SizeInBytesOnly stats") {
    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024,
      extra = Seq(SQLConf.CBO_ENABLED.key -> "false")) {
      val (ak, v1, v2, v3) = (attr("ak"), attr("v1"), attr("v2"), attr("v3"))
      val (bk, ok, ov) = (attr("bk"), attr("ok"), attr("ov"))
      val innerA = StatsTestPlan(Seq(ak, v1, v2, v3), rowCount = 100, AttributeMap(Nil), Some(2600))
      val innerB = StatsTestPlan(Seq(bk), rowCount = 250, AttributeMap(Nil), Some(3000))
      val innerAgg = Join(innerA, innerB, Inner, Some(ak === bk),
        JoinHint(Some(HintInfo(Some(SHUFFLE_HASH))), None))
        .groupBy(ak)(ak, sum(v1).as("s1"), sum(v2).as("s2"), sum(v3).as("s3")).analyze
      assert(innerAgg.stats.sizeInBytes <= 10L * 1024 * 1024)

      val outerBig = StatsTestPlan(
        Seq(ok, ov), rowCount = 1000000, AttributeMap(Nil), Some(50L * 1024 * 1024))
      val outerAgg = outerBig
        .join(innerAgg.where($"s1" > 0), Inner, Some(ok === innerAgg.output.head))
        .groupBy(ok)(sum(ov).as("so"), sum($"s1").as("ss1"), sum($"s2").as("ss2"),
          sum($"s3").as("ss3")).analyze

      val pass1 = Optimize.execute(outerAgg)
      val pass2 = PushPartialAggregationThroughJoin(pass1)
      comparePlans(pass1, pass2)
      // PartialAggregate caps sizeInBytes at child.stats.sizeInBytes under SizeInBytesOnly stats,
      // so pushing `innerA`/`innerB` does not inflate `innerAgg` past 10 MB or demote the outer
      // BroadcastHashJoin to SortMergeJoin (2 PartialAggregates inside `innerAgg`, idempotent).
      val outerJoin = pass1.collectFirst { case j: Join => j }.get
      assert(!outerJoin.left.isInstanceOf[PartialAggregate])
      assert(outerJoin.right.stats.sizeInBytes <= 10L * 1024 * 1024)
      assert(partialAggs(pass1).size === 2)
    }
  }

  test("PartialAggregate width does not inflate compressed or small BHJ build side stats") {
    val (fk, fv, dk, dv) = (attr("fk"), attr("fv"), attr("dk"), attr("dv"))
    val fact = statsPlan(100000000, 16, fk -> Some(colStat(1000)), fv -> None)
    val dim = statsPlan(400000, 16, dk -> Some(colStat(1000)), dv -> None)
    // Compressed scan: 500k rows with 2 MB on-disk size (< 10 MB broadcast threshold), where
    // uncompressed `getOutputSize` with DeferredIntegralSum + count would be 18 MB (> 10 MB).
    val compressedDim = StatsTestPlan(
      Seq(dk, dv), rowCount = 500000,
      AttributeMap(Seq(dk -> colStat(1000))),
      size = Some(BigInt(2L * 1024 * 1024)))

    withPushConf(broadcastThreshold = 10L * 1024 * 1024) {
      Seq(dim, compressedDim).foreach { d =>
        val q = fact.join(d, Inner, Some(fk === dk))
          .groupBy(fk)(sum(fv).as("sf"), sum(dv).as("sd")).analyze
        val opt = Optimize.execute(q)
        val j = opt.collectFirst { case join: Join => join }.get
        assert(j.left.isInstanceOf[PartialAggregate])
        assert(j.right.isInstanceOf[PartialAggregate])
        assert(j.right.stats.sizeInBytes <= d.stats.sizeInBytes)
        assertValidOptimized(q, opt)
      }
    }
  }

  test("PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN_MAX_REDUCTION_RATIO validates range (0.0, 1.0]") {
    Seq(Double.NegativeInfinity, Double.PositiveInfinity, Double.NaN, -1.0, 0.0, 1.1).foreach {
      bad =>
        intercept[IllegalArgumentException] {
          withSQLConf(
            SQLConf.PUSH_PARTIAL_AGGREGATION_THROUGH_JOIN_MAX_REDUCTION_RATIO.key ->
              bad.toString) {}
        }
    }
  }

  test("Dynamic partition pruning protects the broadcast build side from being pushed into") {
    val (fk, fv, dk, dg) = (attr("fk"), attr("fv"), attr("dk"), attr("dg"))
    val fact = statsPlan(1000000, 16, fk -> Some(colStat(1000)), fv -> None)
    val dim = statsPlan(400000, 16, dk -> Some(colStat(1000)), dg -> Some(colStat(10)))

    withPushConf(broadcastThreshold = 10L * 1024 * 1024) {
      // Without a DPP filter protecting it, `dim`'s low-NDV `dg` benefits from pushdown.
      val plainQ = fact.join(dim, Inner, Some(fk === dk))
        .groupBy(dg)(dg, sum(fv).as("s")).analyze
      val plainJoin = Optimize.execute(plainQ).collectFirst { case j: Join => j }.get
      assert(plainJoin.right.exists(_.isInstanceOf[PartialAggregate]))

      // `PartitionPruning` would have frozen `dim` as the `DynamicPruningSubquery`'s `buildQuery`
      // snapshot before this rule runs. `PlanDynamicPruningFilters` later matches the broadcast's
      // build side against that snapshot by `sameResult`; wrapping `dim` in a `PartialAggregate`
      // would make the two diverge and silently turn the filter into `true` (no pruning) instead
      // of failing loudly. The pruned (left) side is unaffected by the DPP filter and may still
      // be pushed.
      //
      // Built directly (no `.analyze()`) reusing the exact same `dim` object in both
      // `DynamicPruningSubquery.buildQuery` and `join.right`, as `PartitionPruning` would: every
      // piece here is already a resolved `AttributeReference`, so the DSL builds a fully resolved
      // plan without the analyzer. Calling `.analyze()` on a plan that references the same `dim`
      // object twice would instead run `DeduplicateRelations`, which renews one copy's ExprIds
      // while leaving `StatsTestPlan.attributeStats` keyed by the old ones -- silently starving
      // that copy of CBO stats and hiding the real pushdown decision this test checks for behind
      // an unrelated "no stats" rejection.
      val dpp = DynamicPruningSubquery(fk, dim, Seq(dk), Seq(0), onlyInBroadcast = true)()
      val dppQ = fact.where(dpp).join(dim, Inner, Some(fk === dk)).groupBy(dg)(dg, sum(fv).as("s"))
      val dppJoin = Optimize.execute(dppQ).collectFirst { case j: Join => j }.get
      assert(!dppJoin.right.exists(_.isInstanceOf[PartialAggregate]))
      assert(dppJoin.left.isInstanceOf[PartialAggregate])
    }
  }

  test("UNION ALL branches sharing a join push independently and preserve canonical equality") {
    val (fk, dk, dg) = (attr("fk"), attr("dk"), attr("dg"))
    val fv = AttributeReference("fv", LongType)()
    val fact = statsPlan(rowCount, 16, fk -> Some(colStat(100)), fv -> None)
    val dim = statsPlan(rowCount, 16, dk -> Some(colStat(100)), dg -> Some(colStat(2)))

    withPushConf() {
      val join = fact.join(dim, Inner, Some(fk === dk))
      val sumBranch = join.groupBy(dg)(dg, sum(fv).as("s"))
      val maxBranch = join.groupBy(dg)(dg, max(fv).as("m"))
      val unionQ = Union(Seq(sumBranch, maxBranch))
      val optUnion = Optimize.execute(unionQ)
      assert(partialAggs(optUnion).size === 4)
      assertValidOptimized(unionQ, optUnion)

      // Identical branches push deterministically to canonically equal subplans so physical
      // `ReuseExchange` can reuse their reduced exchanges.
      val sumBranch1 = fact.join(dim, Inner, Some(fk === dk)).groupBy(dg)(dg, sum(fv).as("s"))
      val identicalQ = Union(Seq(sumBranch1, sumBranch1))
      val optIdentical = Optimize.execute(identicalQ)
      val joins = optIdentical.collect { case j: Join => j }
      assert(joins.size === 2 && joins.forall(_.right.isInstanceOf[PartialAggregate]))
      assert(joins.head.right.sameResult(joins(1).right))
      assert(optIdentical.children.head.sameResult(optIdentical.children(1)))
    }
  }

  test("LazyList aggregateExpressions rewrites cleanly with MergeBuffer single-row lift") {
    val (fk, fv, dk, dp) = (attr("fk"), attr("fv"), attr("dk"), attr("dp"))
    // `fact` (low NDV `fk`) benefits from pushdown; `dim` (unique `dk`) does not, and its own
    // aggregate wraps a non-trivial expression (`dp + 1`) lifted inside `MergeBuffer`.
    val fact = statsPlan(rowCount, 16, fk -> Some(colStat(10)), fv -> None)
    val dim = statsPlan(rowCount, 16, dk -> Some(colStat(rowCount)), dp -> None)

    withPushConf() {
      val agg = fact.join(dim, Inner, Some(fk === dk))
        .groupBy(fk)(sum(fv).as("sf"), sum(dp + 1).as("sd")).analyze.asInstanceOf[Aggregate]
      // Invoke the rule directly on a LazyList-backed Aggregate so earlier optimizer rules cannot
      // eagerly materialize `aggregateExpressions` before `rewriteFinalAggregate` sees it.
      val lazyAgg = agg.copy(aggregateExpressions = agg.aggregateExpressions.to(LazyList))
      assert(lazyAgg.aggregateExpressions.isInstanceOf[LazyList[_]])
      val optimized = PushPartialAggregationThroughJoin(lazyAgg)
      assert(partialAggs(optimized).nonEmpty)
      assertValidOptimized(agg, optimized)
    }
  }

  test("FILTER clause and mixed DISTINCT aggregates over a join are left unpushed") {
    withPushConf(ratio = 1.0) {
      // `isPushableAggExpr`'s `AggregateExpression(fn, Complete, false, None, _)` pattern requires
      // `filter = None`, so a FILTER-clause aggregate fails the whole Aggregate's
      // `aggExprs.forall(isPushableAggExpr)` check and blocks the push entirely.
      val qFilter = testRelation1.join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"p")(sum($"c", filter = Some($"b" > 0)).as("s")).analyze
      assert(partialAggs(Optimize.execute(qFilter)).isEmpty)

      // `RewriteDistinctAggregates.mayNeedtoRewrite` leaves a single distinct aggregate group
      // without a FILTER clause untouched (even mixed with a non-distinct aggregate), so
      // `COUNT(DISTINCT a)` reaches this rule as-is; `isPushableAggExpr`'s `isDistinct = false`
      // guard rejects it, blocking the push of `SUM(c)` in the same Aggregate too.
      val qMixedDistinct = testRelation1.join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"p")(countDistinct($"a").as("cd"), sum($"c").as("s")).analyze
      assert(partialAggs(Optimize.execute(qMixedDistinct)).isEmpty)
    }
  }

  test("GROUP BY expression of the pushed side is evaluated below the PartialAggregate") {
    withPushConf() {
      // `PullOutGroupingExpressions` turns `GROUP BY CAST(a AS LONG)` into an alias in a `Project`
      // between the `Join` and the `Aggregate`; `rewriteJoinSide` must still evaluate that
      // expression below the pushed `PartialAggregate` and group by it there, or the grouping
      // reference would dangle above a join side that no longer computes it. A deterministic
      // widening cast (rather than e.g. `a + 1`, which ANSI mode cannot prove overflow-free) keeps
      // `canPushUnconditionally` satisfied so the left side (low-NDV `a`) still qualifies to push.
      val q = testRelation1.join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"a".cast(LongType))(($"a".cast(LongType)).as("ak"), sum($"c").as("s")).analyze
      val opt = Optimize.execute(q)
      val pas = partialAggs(opt)
      assert(pas.nonEmpty, s"expected a push for GROUP BY of an expression: $opt")
      assert(pas.exists(_.exists(_.expressions.exists(_.exists(_.isInstanceOf[Cast])))),
        s"expected CAST(a AS LONG) evaluated below the PartialAggregate: $opt")
      assertValidOptimized(q, opt)

      // Pairing case for the side-projection no-throw guard (`side.projectList.forall(...)`):
      // `testRelation1`'s `a` has ratio 0.01 <= 0.5, so without that guard `GROUP BY a + 1`
      // (which can overflow under ANSI mode) would push `testRelation1` and evaluate `a + 1` on
      // rows the join discards.
      val unsafeGroupExpr = Add($"a", Literal(1), NumericEvalContext(EvalMode.ANSI))
      val qUnsafeGroup = testRelation1.join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy(unsafeGroupExpr)(unsafeGroupExpr.as("a1"), sum($"c").as("s")).analyze
      assert(partialAggs(Optimize.execute(qUnsafeGroup)).isEmpty)
    }

    withPushConf(ratio = 1.0) {
      // `dim`'s own (`dk`, `p`) pair is jointly unique (`Distinct`), but `dk` alone is not, and
      // `p` is never the join key. `eligibleBenefitRatio` must check uniqueness against `YEAR(p)`
      // itself, not the bare column `p`, or `{dk, p} subsetOf {dk, p}` would wrongly treat this
      // side as "already reduced" under the join key plus the *unwrapped* grouping column and
      // skip a push it should make, purely because the `YEAR(...)` wrapper was dropped (see the
      // `unwrappedGroupExps` comment in `eligibleBenefitRatio`). `rewriteJoinSide` must also
      // evaluate `YEAR(p)` below the pushed `PartialAggregate`, or its grouping reference would
      // dangle above a join side that no longer computes it.
      val fk = attr("fk")
      val dk = attr("dk")
      val p = AttributeReference("p", DateType)()
      val fact = statsPlan(rowCount, 16, fk -> Some(colStat(10)))
      val dim = Distinct(statsPlan(rowCount, 16, dk -> Some(colStat(10)), p -> Some(colStat(10))))

      val qManyToOne = fact.join(dim, Inner, Some(fk === dk))
        .groupBy(Year(p))(Year(p).as("yr"), count(1).as("cnt")).analyze
      val optManyToOne = Optimize.execute(qManyToOne)
      val joinManyToOne = optManyToOne.collectFirst { case j: Join => j }.get
      assert(joinManyToOne.right.isInstanceOf[PartialAggregate],
        s"expected YEAR(p) grouping to still push despite dim's own (dk, p) uniqueness:" +
          s" $optManyToOne")
      assert(joinManyToOne.right.exists(_.expressions.exists(_.exists(_.isInstanceOf[Year]))),
        s"expected YEAR(p) evaluated below the PartialAggregate: $optManyToOne")
      assertValidOptimized(qManyToOne, optManyToOne)
    }
  }

  test("DPP protection: build-side flip and subqueries/nested plans inside build side") {
    // 1. Build-side flip: pushing COUNT(wide_str) narrows `fact` (14.8 MB -> ~4 MB) below a
    //    DPP-protected `dim` (6.4 MB), which would flip BHJ build side from right to left and
    //    drop DPP. The rewrite must be rejected so `dim` stays the broadcast build side.
    val (fk, dk, dg) = (attr("fk"), attr("dk"), attr("dg"))
    val wideStr = AttributeReference("comment", StringType)()
    val wideColStat = ColumnStat(
      distinctCount = Some(100000), avgLen = Some(50), maxLen = Some(50), nullCount = Some(0))
    val wideFact = StatsTestPlan(
      Seq(fk, wideStr), rowCount = 200000,
      attributeStats = AttributeMap(Seq(fk -> colStat(1000), wideStr -> wideColStat)),
      size = Some(14800000))
    val dppDim = StatsTestPlan(
      Seq(dk, dg), rowCount = 400000,
      attributeStats = AttributeMap(Seq(dk -> colStat(1000), dg -> colStat(10))),
      size = Some(6400000))
    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024) {
      val dpp = DynamicPruningSubquery(fk, dppDim, Seq(dk), Seq(0), onlyInBroadcast = true)()
      val qFlip = wideFact.where(dpp).join(dppDim, Inner, Some(fk === dk))
        .groupBy(dg)(dg, count(wideStr).as("cnt"))
      assert(partialAggs(Optimize.execute(qFlip)).isEmpty)
    }

    // 2. Subquery inside a DPP-protected broadcast build side must not be rewritten by either
    //    PushPartialAggregationThroughJoin.
    val (rk, rv, qk, sk, lk) = (attr("rk"), attr("rv"), attr("qk"), attr("sk"), attr("lk"))
    val rRel = statsPlan(rowCount, 16, rk -> Some(colStat(10)), rv -> None)
    val qRel = statsPlan(rowCount, 16, qk -> Some(colStat(10)))
    val sRel = StatsTestPlan(
      Seq(sk), rowCount = 1000000,
      attributeStats = AttributeMap(Seq(sk -> colStat(10))),
      size = Some(20L * 1024 * 1024))
    val lRel = statsPlan(rowCount, 16, lk -> Some(colStat(1000)))
    withPushConf(ratio = 0.5, broadcastThreshold = 10L * 1024 * 1024) {
      val scalarInner = ScalarSubquery(
        rRel.join(qRel, Inner, Some(rk === qk)).groupBy()(max(rv).as("m")))
      val filteredBuild = dppDim.where(dg === scalarInner)
      val dppSub = DynamicPruningSubquery(
        fk, filteredBuild, Seq(dk), Seq(0), onlyInBroadcast = true)()
      val qSub = wideFact.where(dppSub).join(filteredBuild, Inner, Some(fk === dk))
      val optSub = Optimize.execute(qSub)
      assert(optSub.subqueriesAll.forall(p => partialAggs(p).isEmpty))
      // Control: without exchange reuse (DPP protection off), the inner scalar subquery pushes.
      withSQLConf(SQLConf.EXCHANGE_REUSE_ENABLED.key -> "false") {
        assert(Optimize.execute(qSub).subqueriesAll.exists(p => partialAggs(p).nonEmpty))
      }

      // LeftSemi join inside a subquery on a DPP-protected broadcast build side. `sRel` is
      // larger than the 10 MB broadcast threshold (while `filteredSemiBuild` stays broadcastable)
      // so `PushPartialAggregationThroughJoin` would otherwise deduplicate `sRel` if DPP
      // protection did not block it.
      val plainSemi = lRel.join(sRel, LeftSemi, Some(lk === sk))
      assert(partialAggs(Optimize.execute(plainSemi)).size === 1)
      val semiSub = ScalarSubquery(plainSemi.groupBy()(count(1).as("c")))
      val filteredSemiBuild = dppDim.where(dg === semiSub)
      val dppSemi = DynamicPruningSubquery(
        fk, filteredSemiBuild, Seq(dk), Seq(0), onlyInBroadcast = true)()
      val qSemiSub = wideFact.where(dppSemi).join(filteredSemiBuild, Inner, Some(fk === dk))
      val optSemiSub = Optimize.execute(qSemiSub)
      assert(optSemiSub.subqueriesAll.forall(p => partialAggs(p).isEmpty))

      // 3. Nested Aggregate(Join) as DPP build side: `dppProtectedPlans` protects inner join.
      //    Include `.select(rk, rv)` so ColumnPruning does not reshape `nestedBuild` relative to
      //    the pre-captured `dppNested.buildQuery` (mirroring PartitionPruning after OpOpt).
      val nestedBuild = rRel.join(qRel, Inner, Some(rk === qk)).select(rk, rv)
        .groupBy(rk)(rk, sum(rv).as("sr"))
      val dppNested = DynamicPruningSubquery(
        fk, nestedBuild, Seq(rk), Seq(0), onlyInBroadcast = true)()
      val qNested = wideFact.where(dppNested).join(nestedBuild, Inner, Some(fk === rk))
      assert(partialAggs(Optimize.execute(qNested)).isEmpty)
    }
  }

  test("DPP protection: combined filters, BroadcastValueProjection, and distinct") {
    val (fk, dk, dg, ob) = (attr("fk"), attr("dk"), attr("dg"), attr("ob"))
    val bigFact = statsPlan(1000000, 16, fk -> Some(colStat(1000)))
    val dppDim = StatsTestPlan(
      Seq(dk, dg), rowCount = 400000,
      attributeStats = AttributeMap(Seq(dk -> colStat(1000), dg -> colStat(10))),
      size = Some(6400000))
    val otherBuild = statsPlan(5, 8, ob -> None)

    withPushConf(ratio = 0.5, broadcastThreshold = 10L * 1024 * 1024) {
      // 1. DPP build side carrying its own DPP conjunct in a combined Filter.
      val dppOnDim = DynamicPruningSubquery(
        dg, otherBuild, Seq(ob), Seq(0), onlyInBroadcast = true)()
      val combinedDim = Filter(And(dg === 1, dppOnDim), dppDim)
      val strippedDim = Filter(dg === 1, dppDim)
      val dppOuter = DynamicPruningSubquery(
        fk, strippedDim, Seq(dk), Seq(0), onlyInBroadcast = true)()
      val qCombined = bigFact.where(dppOuter).join(combinedDim, Inner, Some(fk === dk))
        .groupBy(dg)(dg, count(1).as("c"))
      val joinCombined = Optimize.execute(qCombined).collectFirst { case j: Join => j }.get
      assert(joinCombined.left.isInstanceOf[PartialAggregate])
      assert(!joinCombined.right.exists(_.isInstanceOf[PartialAggregate]))
      // Control: without exchange reuse (DPP protection off), `combinedDim` pushes.
      withSQLConf(SQLConf.EXCHANGE_REUSE_ENABLED.key -> "false") {
        val jOff = Optimize.execute(qCombined).collectFirst { case j: Join => j }.get
        assert(jOff.right.isInstanceOf[PartialAggregate])
      }

      // 2. BroadcastValueProjection sourcePlan is protected just like buildQuery.
      val proj = BroadcastValueProjection(dppDim, Seq(dk), dk)
      val dppProj = DynamicPruningSubquery(
        fk, otherBuild, Seq(ob), Seq(0), onlyInBroadcast = true)(Some(proj))
      val qProj = bigFact.where(dppProj).join(dppDim, Inner, Some(fk === dk))
        .groupBy(dg)(dg, count(1).as("c"))
      val joinProj = Optimize.execute(qProj).collectFirst { case j: Join => j }.get
      assert(joinProj.left.isInstanceOf[PartialAggregate])
      assert(!joinProj.right.exists(_.isInstanceOf[PartialAggregate]))

      // 3. DPP-protected broadcast build side stays undeduplicated under group-only and
      //    all-DISTINCT aggregates (`tryPushDistinct`), while the probe side still deduplicates.
      val dppDist = DynamicPruningSubquery(fk, dppDim, Seq(dk), Seq(0), onlyInBroadcast = true)()
      val qDppGroupOnly = bigFact.where(dppDist).join(dppDim, Inner, Some(fk === dk))
        .groupBy(dg)(dg)
      val joinDppGroupOnly = Optimize.execute(qDppGroupOnly).collectFirst { case j: Join => j }.get
      assert(joinDppGroupOnly.left.isInstanceOf[PartialAggregate])
      assert(!joinDppGroupOnly.right.exists(_.isInstanceOf[PartialAggregate]))

      val qDppAllDistinct = bigFact.where(dppDist).join(dppDim, Inner, Some(fk === dk))
        .groupBy(dg)(dg, countDistinct(fk).as("cd"))
      val joinDppAllDistinct =
        Optimize.execute(qDppAllDistinct).collectFirst { case j: Join => j }.get
      assert(joinDppAllDistinct.left.isInstanceOf[PartialAggregate])
      assert(!joinDppAllDistinct.right.exists(_.isInstanceOf[PartialAggregate]))
    }
  }

  test("Reject unsupported join shapes, non-deterministic expressions, and unsupported aggs") {
    withPushConf(ratio = 1.0) {
      // 1. Residual cross-side non-equality predicate (`b > y`).
      val qResidual = testRelation1
        .join(testRelation2, Inner, Some($"a" === $"x" && $"b" > $"y"))
        .groupBy($"y")(sum($"c").as("s")).analyze
      assert(partialAggs(Optimize.execute(qResidual)).isEmpty)

      // 2. FullOuter equi-join with non-distinct aggregate is not pushed.
      val qFullOuter = testRelation1.join(testRelation2, FullOuter, Some($"a" === $"x"))
        .groupBy($"y")(sum($"c").as("s")).analyze
      assert(partialAggs(Optimize.execute(qFullOuter)).isEmpty)

      // 3. Non-deterministic aggregate argument and non-deterministic intermediate projection.
      val qNonDetAgg = Aggregate(
        Seq(uniqueAttrP),
        Seq(Alias(sum(attrC.cast(DoubleType) + Rand(1L)), "s")()),
        Join(testRelation1, testRelationUnique, Inner, Some(attrA === uniqueAttrP), JoinHint.NONE))
      assert(partialAggs(PushPartialAggregationThroughJoin(qNonDetAgg)).isEmpty)
      val qNonDetProj = testRelation1.join(testRelationUnique, Inner, Some($"a" === $"p"))
        .select($"p", ($"c" + Rand(1L)).as("cr"))
        .groupBy($"p")(sum($"cr").as("s")).analyze
      assert(partialAggs(Optimize.execute(qNonDetProj)).isEmpty)

      // 4. Unsupported aggregate functions (`StddevSamp`, `CollectList`).
      val qStddev = testRelation1.join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"p")(StddevSamp($"c").toAggregateExpression().as("sd")).analyze
      assert(partialAggs(Optimize.execute(qStddev)).isEmpty)
      val qCollect = testRelation1.join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"p")(CollectList($"c").toAggregateExpression().as("cl")).analyze
      assert(partialAggs(Optimize.execute(qCollect)).isEmpty)
    }
  }

  test("Hash-aggregate buffer mutability guard and all-DISTINCT join-child deduplication") {
    withPushConf(ratio = 0.99) {
      // 1. Right-side non-hash-aggregatable buffer (`MIN(string)`) keeps right side unwrapped,
      //    while `MIN(int)` over the exact same join shape pushes the right side (control).
      val rx = attr("rx")
      val rs = AttributeReference("rs", StringType)()
      val ri = attr("ri")
      val strRight = statsPlan(rowCount, 16, rx -> Some(colStat(10)), rs -> None)
      val intRight = statsPlan(rowCount, 16, rx -> Some(colStat(10)), ri -> None)
      val qRightMinStr = testRelationUnique
        .join(strRight, Inner, Some(uniqueAttrP === rx))
        .groupBy(uniqueAttrP)(min(rs).as("ms")).analyze
      val rightMinJoin = Optimize.execute(qRightMinStr).collectFirst { case j: Join => j }.get
      assert(!rightMinJoin.right.isInstanceOf[PartialAggregate])
      val qRightMinInt = testRelationUnique
        .join(intRight, Inner, Some(uniqueAttrP === rx))
        .groupBy(uniqueAttrP)(min(ri).as("mi")).analyze
      val rightMinIntJoin = Optimize.execute(qRightMinInt).collectFirst { case j: Join => j }.get
      assert(rightMinIntJoin.right.isInstanceOf[PartialAggregate])

      // 2. Zero-reference idempotent aggregate (`MIN('abc')`) stays above the join while only the
      //    reducible side receives a buffer-free group-only PartialAggregate (the unique right
      //    side with CBO ratio == 1.0 is rejected for thresholds < 1.0 via `uniqueBand`).
      val qZeroRefStr = testRelation1.join(testRelationUnique, Inner, Some($"a" === $"p"))
        .groupBy($"p")(min(Literal("abc")).as("ms")).analyze
      val optZeroRefStr = Optimize.execute(qZeroRefStr)
      val zeroRefPas = partialAggs(optZeroRefStr)
      assert(zeroRefPas.size === 1 && zeroRefPas.head.bufferAttributes.isEmpty)
      assertValidOptimized(qZeroRefStr, optZeroRefStr)

      // 3. Positive all-DISTINCT aggregate deduplicates reducible join children (`b` NDV = 100 ->
      //    both sides push), while skipping a side whose CBO ratio == 1.0 for thresholds < 1.0
      //    (`c` NDV = 1000 == rowCount -> only right side pushes).
      val qAllDistinctBoth = testRelation1.join(testRelation2, Inner, Some($"a" === $"x"))
        .groupBy($"y")(countDistinct($"b").as("cd")).analyze
      val optDistinctBoth = Optimize.execute(qAllDistinctBoth)
      assert(partialAggs(optDistinctBoth).size === 2)
      assertValidOptimized(qAllDistinctBoth, optDistinctBoth)

      val qAllDistinctUniqueLeft = testRelation1.join(testRelation2, Inner, Some($"a" === $"x"))
        .groupBy($"y")(countDistinct($"c").as("cd")).analyze
      val optDistinctUniqueLeft = Optimize.execute(qAllDistinctUniqueLeft)
      assert(partialAggs(optDistinctUniqueLeft).size === 1)
      assertValidOptimized(qAllDistinctUniqueLeft, optDistinctUniqueLeft)
    }
  }

  test("Unpushed non-nullable COUNT column does not reshape DPP build side") {
    val fk = attr("fk")
    val dk = attr("dk")
    val dg = attr("dg")
    val da = AttributeReference("da", IntegerType, nullable = false)()
    val db = AttributeReference("db", IntegerType, nullable = true)()
    val bigFact = statsPlan(1000000, 16, fk -> Some(colStat(10)))
    val dppDim = StatsTestPlan(
      Seq(dk, dg, da, db), rowCount = 400000,
      attributeStats = AttributeMap(Seq(dk -> colStat(1000), dg -> colStat(10))),
      size = Some(6400000))

    // DPP-protected unpushed right side with non-nullable `da` referenced only by COUNT(da, db).
    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024) {
      val dpp = DynamicPruningSubquery(fk, dppDim, Seq(dk), Seq(0), onlyInBroadcast = true)()
      val qDppCount = Aggregate(
        Seq(dg), Seq(dg, Alias(Count(Seq(da, db)).toAggregateExpression(), "cnt")()),
        bigFact.where(dpp).join(dppDim, Inner, Some(fk === dk)))
      val opt = PushPartialAggregationThroughJoin(qDppCount)
      val j = opt.collectFirst { case join: Join => join }.get
      assert(j.left.isInstanceOf[PartialAggregate], s"expected probe side pushed: $opt")
      assert(j.right.sameResult(dppDim), s"DPP build side was reshaped: ${j.right}")
      assert(j.right.output === dppDim.output, s"DPP build side output pruned: ${j.right.output}")
      assertValidOptimized(qDppCount, opt)
    }
  }

  test("No RuleId pruning across shared Aggregate instances and pattern-pruned subquery push") {
    val (fk, dk, dg, rk, rv, qk) =
      (attr("fk"), attr("dk"), attr("dg"), attr("rk"), attr("rv"), attr("qk"))
    val fv = AttributeReference("fv", LongType)()
    val f = statsPlan(rowCount, 16, fk -> Some(colStat(10)), fv -> None)
    val d = statsPlan(rowCount, 16, dk -> Some(colStat(10)), dg -> Some(colStat(10)))
    val rRel = statsPlan(rowCount, 16, rk -> Some(colStat(10)), rv -> None)
    val qRel = statsPlan(rowCount, 16, qk -> Some(colStat(10)))
    val bigFact = statsPlan(1000000, 16, fk -> Some(colStat(1000)))

    // 1. Re-applying to an Aggregate instance left unpushed under DPP protection on a prior
    //    invocation must still push it standalone (would be wrongly skipped if
    //    `transformUpWithPruning` marked `agg` with a `RuleId`).
    withPushConf(ratio = 0.5, broadcastThreshold = 10L * 1024 * 1024) {
      val agg = Aggregate(
        Seq(rk), Seq(rk, Alias(sum(rv), "sr")()),
        rRel.join(qRel, Inner, Some(rk === qk)))
      val dpp = DynamicPruningSubquery(fk, agg, Seq(rk), Seq(0), onlyInBroadcast = true)()
      val dppOuter = bigFact.where(dpp).join(agg, Inner, Some(fk === rk))
      assert(partialAggs(PushPartialAggregationThroughJoin(dppOuter)).isEmpty)

      val standalone = PushPartialAggregationThroughJoin(agg)
      assert(partialAggs(standalone).size === 2)
    }

    // 2. Compatibility of the early `containsAllPatterns(AGGREGATE, JOIN)` guard and subquery
    //    traversal: a query whose only Aggregate-over-Join sits inside a ScalarSubquery hosted on
    //    a Filter, Project, or Join condition still gets pushed there.
    withPushConf(ratio = 1.0) {
      val subAgg = Aggregate(Nil, Seq(Alias(sum(fv), "s")()),
        f.join(d, Inner, Some(fk === dk)))
      val outerOnlyFilter = Filter(ScalarSubquery(subAgg) > 0L, LocalRelation(attr("x")))
      val optSub = PushPartialAggregationThroughJoin(outerOnlyFilter)
      assert(optSub.subqueriesAll.exists(p => partialAggs(p).size === 2),
        s"expected ScalarSubquery Aggregate-over-Join to be pushed: $optSub")

      val outerProj = Project(Seq(Alias(ScalarSubquery(subAgg), "sq")()), LocalRelation(attr("x")))
      val optProj = PushPartialAggregationThroughJoin(outerProj)
      assert(optProj.subqueriesAll.exists(p => partialAggs(p).size === 2),
        s"expected Project-hosted ScalarSubquery to be pushed: $optProj")

      val (lx, rx) = (attr("lx"), attr("rx"))
      val outerJoinCond = Join(
        LocalRelation(lx), LocalRelation(rx), Inner,
        Some(lx === rx && lx.cast(LongType) === ScalarSubquery(subAgg)), JoinHint.NONE)
      val optJoinCond = PushPartialAggregationThroughJoin(outerJoinCond)
      assert(optJoinCond.subqueriesAll.exists(p => partialAggs(p).size === 2),
        s"expected Join-condition ScalarSubquery to be pushed: $optJoinCond")
    }
  }

  test("Throwable complex equi-join keys and NullType <=> keys are not pushed") {
    val sAttr = AttributeReference("s", StringType)()
    val vAttr = AttributeReference("v", IntegerType)()
    val dkAttr = attr("dk")
    val dsAttr = AttributeReference("ds", StringType)()
    val leftRel = statsPlan(rowCount, 16, sAttr -> Some(colStat(10)), vAttr -> None)
    val rightRel = statsPlan(rowCount, 16, dkAttr -> Some(colStat(10)), dsAttr -> Some(colStat(10)))

    // 1. ANSI CAST(s AS INT) as equi-join key can throw -> left side must not be pushed.
    withPushConf(ratio = 0.5) {
      val ansiCastKey = Cast(sAttr, IntegerType, evalMode = EvalMode.ANSI)
      val qThrowKey = Aggregate(
        Nil, Seq(Alias(sum(vAttr), "sv")()),
        Join(leftRel, rightRel, Inner, Some(ansiCastKey === dkAttr), JoinHint.NONE))
      val optThrow = PushPartialAggregationThroughJoin(qThrowKey)
      val jThrow = optThrow.collectFirst { case j: Join => j }.get
      assert(!jThrow.left.isInstanceOf[PartialAggregate],
        s"throwable ANSI CAST join key must not be pushed: $optThrow")
      assert(jThrow.right.isInstanceOf[PartialAggregate])

      // Safe Upper/Lower equi-join key (Q24a/b pattern) still pushes.
      val qUpperKey = Aggregate(
        Nil, Seq(Alias(sum(vAttr), "sv")()),
        Join(leftRel, rightRel, Inner, Some(Upper(sAttr) === dsAttr), JoinHint.NONE))
      val optUpper = PushPartialAggregationThroughJoin(qUpperKey)
      assert(partialAggs(optUpper).size === 2,
        s"safe UPPER join key must still push: $optUpper")
    }

    // 2. EqualNullSafe (<=>) keeps EqualNullSafe intact (never downgrades to EqualTo), including
    //    NullType keys, plain attribute keys (1 grouping col, not Coalesce+IsNull), and complex
    //    expressions (1 pulled-out col).
    withPushConf(ratio = 1.0) {
      val nk1 = AttributeReference("nk1", NullType)()
      val nk2 = AttributeReference("nk2", NullType)()
      val lNull = LocalRelation(nk1, vAttr)
      val rNull = LocalRelation(nk2)
      val qNullSafe = Aggregate(
        Nil, Seq(Alias(sum(vAttr), "sv")()),
        Join(lNull, rNull, Inner, Some(EqualNullSafe(nk1, nk2)), JoinHint.NONE))
      val optNull = PushPartialAggregationThroughJoin(qNullSafe)
      val jNull = optNull.collectFirst { case j: Join => j }.get
      assert(jNull.condition === Some(EqualNullSafe(nk1, nk2)))
      assert(jNull.left.asInstanceOf[PartialAggregate].groupingExpressions === Seq(nk1))
      assert(jNull.right.asInstanceOf[PartialAggregate].groupingExpressions === Seq(nk2))

      val qUpperNullSafe = Aggregate(
        Nil, Seq(Alias(sum(vAttr), "sv")()),
        Join(leftRel, rightRel, Inner, Some(EqualNullSafe(Upper(sAttr), dsAttr)), JoinHint.NONE))
      val optUpperNullSafe = PushPartialAggregationThroughJoin(qUpperNullSafe)
      val jUpper = optUpperNullSafe.collectFirst { case j: Join => j }.get
      val lPa = jUpper.left.asInstanceOf[PartialAggregate]
      val rPa = jUpper.right.asInstanceOf[PartialAggregate]
      assert(lPa.groupingExpressions.size === 1)
      assert(rPa.groupingExpressions === Seq(dsAttr))
      assert(jUpper.condition === Some(EqualNullSafe(lPa.groupingExpressions.head, dsAttr)))
    }
  }

  test("Duplicate complex equi-join keys on the same side are pulled out only once") {
    val sAttr = AttributeReference("s", StringType)()
    val vAttr = AttributeReference("v", IntegerType)()
    val dxAttr = attr("dx")
    val dyAttr = attr("dy")
    val leftRel = statsPlan(rowCount, 16, sAttr -> Some(colStat(10)), vAttr -> None)
    val rightRel = statsPlan(rowCount, 16, dxAttr -> Some(colStat(10)), dyAttr -> Some(colStat(10)))

    // `ON UPPER(s) = dx AND UPPER(s) = dy` repeats the same complex left key twice.
    withPushConf(ratio = 0.5) {
      val dupKeyCond = And(EqualTo(Upper(sAttr), dxAttr), EqualTo(Upper(sAttr), dyAttr))
      val q = Aggregate(
        Nil, Seq(Alias(sum(vAttr), "sv")()),
        Join(leftRel, rightRel, Inner, Some(dupKeyCond), JoinHint.NONE))
      val opt = PushPartialAggregationThroughJoin(q)
      val j = opt.collectFirst { case j: Join => j }.get
      val leftPa = j.left.asInstanceOf[PartialAggregate]
      // Both key positions must resolve to the same pulled-out grouping column, not one each.
      assert(leftPa.groupingExpressions.size === 1,
        s"duplicate UPPER(s) keys must share one pulled-out grouping column: $opt")
      assert(j.condition.exists {
        case And(EqualTo(l1: Attribute, _), EqualTo(l2: Attribute, _)) => l1.exprId == l2.exprId
        case _ => false
      }, s"both join key positions must reference the same pulled-out attribute: $opt")

      // Tier 1: when `UPPER(s)` is already an aliased grouping key in the intermediate Project
      // (as `PullOutGroupingExpressions` produces), reuse that alias instead of creating a second
      // `_pullout_left` attribute so SMJ's HashPartitioning stays aligned with the post-join Agg.
      val grpAlias = Alias(Upper(sAttr), "_groupingexpression")()
      val qGrpMatch = Aggregate(
        Seq(grpAlias.toAttribute), Seq(grpAlias.toAttribute, Alias(sum(vAttr), "sv")()),
        Project(
          Seq(vAttr, grpAlias),
          Join(leftRel, rightRel, Inner, Some(EqualTo(Upper(sAttr), dxAttr)), JoinHint.NONE)))
      val optGrpMatch = PushPartialAggregationThroughJoin(qGrpMatch)
      val jGrp = optGrpMatch.collectFirst { case j: Join => j }.get
      val paGrp = jGrp.left.asInstanceOf[PartialAggregate]
      assert(paGrp.groupingExpressions === Seq(grpAlias.toAttribute),
        s"expected PartialAggregate to reuse existing grouping alias: $optGrpMatch")
      assert(jGrp.condition === Some(EqualTo(grpAlias.toAttribute, dxAttr)),
        s"expected Join condition to reuse existing grouping alias: $optGrpMatch")

      // Tier 2: when every column referenced by a complex join key is already an exact
      // (binary-stable, non-float) grouping attribute, keep the key expression directly on the
      // join instead of pulling it out, avoiding a redundant grouping key and keeping original
      // column partitioning/ordering info intact.
      val kInt = AttributeReference("k", IntegerType)()
      val dkLong = AttributeReference("dk_l", LongType)()
      val leftIntRel = statsPlan(rowCount, 16, kInt -> Some(colStat(10)), vAttr -> None)
      val rightLongRel = statsPlan(rowCount, 16, dkLong -> Some(colStat(10)))
      val castKey = Cast(kInt, LongType, evalMode = EvalMode.ANSI)
      val qKeepOrig = Aggregate(
        Seq(kInt), Seq(kInt, Alias(sum(vAttr), "sv")()),
        Join(leftIntRel, rightLongRel, Inner, Some(EqualTo(castKey, dkLong)), JoinHint.NONE))
      val optKeepOrig = PushPartialAggregationThroughJoin(qKeepOrig)
      val jKeep = optKeepOrig.collectFirst { case j: Join => j }.get
      val paKeep = jKeep.left.asInstanceOf[PartialAggregate]
      assert(paKeep.groupingExpressions === Seq(kInt),
        s"expected PartialAggregate to group only by exact original column k: $optKeepOrig")
      assert(jKeep.condition === Some(EqualTo(castKey, dkLong)),
        s"expected Join condition to keep original Cast(k AS BIGINT) expression: $optKeepOrig")

      // Safety guard on Tier 2: non-binary-collated columns (e.g. UTF8_LCASE, where U+212A Kelvin
      // sign (3 UTF-8 bytes) and 'k' (1 byte) compare equal yet have different OCTET_LENGTH) are
      // NOT bit-exact, so OCTET_LENGTH(cs) must still be pulled out rather than omitted from keys.
      val csAttr = AttributeReference("cs", StringType("UTF8_LCASE"))()
      val leftColRel = statsPlan(rowCount, 16, csAttr -> Some(colStat(10)), vAttr -> None)
      val qCollated = Aggregate(
        Seq(csAttr), Seq(csAttr, Alias(sum(vAttr), "sv")()),
        Join(leftColRel, rightRel, Inner, Some(EqualTo(OctetLength(csAttr), dxAttr)),
          JoinHint.NONE))
      val optCollated = PushPartialAggregationThroughJoin(qCollated)
      val jCollated = optCollated.collectFirst { case j: Join => j }.get
      val paCollated = jCollated.left.asInstanceOf[PartialAggregate]
      assert(paCollated.groupingExpressions.size === 2,
        s"non-binary-collated key must still pull out OCTET_LENGTH(cs): $optCollated")
    }
  }

  test("Reference-free deterministic alias in the intermediate Project does not block pushdown") {
    val fkAttr = attr("fk")
    val faAttr = attr("fa")
    val fvAttr = AttributeReference("fv", IntegerType)()
    val dkAttr = attr("dk")
    val leftRel = statsPlan(rowCount, 16,
      fkAttr -> Some(colStat(10)), faAttr -> Some(colStat(10)), fvAttr -> None)
    val rightRel = statsPlan(rowCount, 16, dkAttr -> Some(colStat(10)))
    val labelAlias = Alias(Literal("lbl"), "label")()

    // `label` is a deterministic, reference-free grouping column: it stays above the join in the
    // post-join Project rather than aborting the push or polluting either PartialAggregate's keys.
    withPushConf(ratio = 0.5) {
      val project = Project(
        Seq(labelAlias, faAttr, fvAttr),
        Join(leftRel, rightRel, Inner, Some(fkAttr === dkAttr), JoinHint.NONE))
      val q = Aggregate(
        Seq(labelAlias.toAttribute, faAttr),
        Seq(labelAlias.toAttribute, faAttr, Alias(sum(fvAttr), "sv")()),
        project)
      val opt = PushPartialAggregationThroughJoin(q)
      val pas = partialAggs(opt)
      assert(pas.size === 2,
        s"reference-free `label` alias must not abort the whole push: $opt")
      assert(pas.forall(!_.groupingExpressions.contains(labelAlias.toAttribute)),
        s"reference-free `label` alias must stay above the join, not in PartialAggregate: $opt")

      // Symmetric safety: a throwable reference-free alias (e.g. ANSI 1 / 0) stays above the join
      // and must not asymmetrically block pushing the left side.
      val badConst = Alias(Divide(Literal(1.0), Literal(0.0), NumericEvalContext(EvalMode.ANSI)),
        "bad")()
      val qBadConst = Aggregate(
        Seq(badConst.toAttribute, faAttr),
        Seq(badConst.toAttribute, faAttr, Alias(sum(fvAttr), "sv")()),
        Project(
          Seq(badConst, faAttr, fvAttr),
          Join(leftRel, rightRel, Inner, Some(fkAttr === dkAttr), JoinHint.NONE)))
      val optBad = PushPartialAggregationThroughJoin(qBadConst)
      val jBad = optBad.collectFirst { case j: Join => j }.get
      assert(jBad.left.isInstanceOf[PartialAggregate] && jBad.right.isInstanceOf[PartialAggregate],
        s"reference-free throwable alias must stay above join without blocking left push: $optBad")
    }
  }

  test("DPP filter pushed below Project preserves broadcast build-side protection") {
    val (fk, dk, dg, flag, d2k) = (attr("fk"), attr("dk"), attr("dg"), attr("flag"), attr("d2k"))
    val bigFact = statsPlan(1000000, 16, fk -> Some(colStat(10)))
    val dim1 = StatsTestPlan(
      Seq(dk, dg, flag), rowCount = 400000,
      attributeStats = AttributeMap(Seq(
        dk -> colStat(1000), dg -> colStat(10), flag -> colStat(2))),
      size = Some(6400000))
    val dim2 = statsPlan(5, 8, d2k -> None)
    val dpp1 = DynamicPruningSubquery(dg, dim2, Seq(d2k), Seq(0), onlyInBroadcast = true)()
    val pushedBuild = Project(Seq(dk, dg), Filter(And(flag === 1, dpp1), dim1))
    val frozenAboveProj = Filter(dpp1, Project(Seq(dk, dg), Filter(flag === 1, dim1)))
    val frozenWithoutDpp1 = Project(Seq(dk, dg), Filter(flag === 1, dim1))

    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024) {
      Seq(frozenAboveProj, frozenWithoutDpp1).foreach { frozen =>
        val dpp2 = DynamicPruningSubquery(fk, frozen, Seq(dk), Seq(0), onlyInBroadcast = true)()
        val q = Aggregate(
          Seq(dg), Seq(dg, Alias(count(1), "c")()),
          bigFact.where(dpp2).join(pushedBuild, Inner, Some(fk === dk)))
        val j = PushPartialAggregationThroughJoin(q).collectFirst { case join: Join => join }.get
        assert(j.left.isInstanceOf[PartialAggregate])
        assert(!j.right.exists(_.isInstanceOf[PartialAggregate]),
          s"DPP build side with pushed-down DPP filter must stay protected: $j")
      }
      // With `spark.sql.exchange.reuse = false`, DPP protection turns off and right side pushes.
      withSQLConf(SQLConf.EXCHANGE_REUSE_ENABLED.key -> "false") {
        val dpp2 = DynamicPruningSubquery(
          fk, frozenAboveProj, Seq(dk), Seq(0), onlyInBroadcast = true)()
        val q = Aggregate(
          Seq(dg), Seq(dg, Alias(count(1), "c")()),
          bigFact.where(dpp2).join(pushedBuild, Inner, Some(fk === dk)))
        val j = PushPartialAggregationThroughJoin(q).collectFirst { case join: Join => join }.get
        assert(j.right.isInstanceOf[PartialAggregate])
      }
    }
  }

  test("DPP protection covers statically-SMJ sides eligible for AQE runtime broadcast") {
    val (fk, fv, dk, dg) = (attr("fk"), attr("fv"), attr("dk"), attr("dg"))
    // Both sides exceed the 10 MB static threshold (statically planned as SMJ), while `fact`'s
    // post-partial size still exceeds 10 MB (20 MB, 500k groups * 24 B = 12 MB > 10 MB) so
    // pushing `fact` alone does not flip the join into broadcasting `fact`.
    val bigFact = StatsTestPlan(
      Seq(fk, fv), rowCount = 2000000,
      attributeStats = AttributeMap(Seq(fk -> colStat(500000))),
      size = Some(48000000))
    val largeDim = StatsTestPlan(
      Seq(dk, dg), rowCount = 1000000,
      attributeStats = AttributeMap(Seq(dk -> colStat(1000), dg -> colStat(10))),
      size = Some(20000000))
    val dpp = DynamicPruningSubquery(fk, largeDim, Seq(dk), Seq(0), onlyInBroadcast = true)()
    val baseQ = Aggregate(
      Seq(dg), Seq(dg, Alias(sum(fv), "s")()),
      bigFact.where(dpp).join(largeDim, Inner, Some(fk === dk)))

    // 1. AQE ON with default adaptive threshold (inherits 10 MB): statically SMJ, but AQE may
    //    convert `largeDim` to a BHJ build side at runtime, so `largeDim` must stay protected
    //    while `bigFact` still pushes.
    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024,
        extra = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true")) {
      val j = PushPartialAggregationThroughJoin(baseQ).collectFirst { case j: Join => j }.get
      assert(j.left.isInstanceOf[PartialAggregate])
      assert(!j.right.exists(_.isInstanceOf[PartialAggregate]),
        s"AQE-broadcastable DPP side must stay protected: $j")
    }

    // 2. Static threshold = -1, adaptive threshold = 10 MB: AQE can still dynamically broadcast
    //    `largeDim` at runtime, so `largeDim` must remain protected.
    withPushConf(ratio = 1.0, broadcastThreshold = -1L,
        extra = Seq(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
          SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> s"${10L * 1024 * 1024}")) {
      val j = PushPartialAggregationThroughJoin(baseQ).collectFirst { case j: Join => j }.get
      assert(!j.right.exists(_.isInstanceOf[PartialAggregate]),
        s"DPP side eligible via adaptive.autoBroadcastJoinThreshold must stay protected: $j")
    }

    // 3. Any plan referenced by a DynamicPruningSubquery stays protected regardless of AQE / hint
    //    configuration (and is free to push only when `exchangeReuseEnabled = false`).
    Seq(
      Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false"),
      Seq(
        SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.ADAPTIVE_AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1")
    ).foreach { extraConf =>
      withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024, extra = extraConf) {
        val j = PushPartialAggregationThroughJoin(baseQ).collectFirst { case j: Join => j }.get
        assert(j.left.isInstanceOf[PartialAggregate])
        assert(!j.right.exists(_.isInstanceOf[PartialAggregate]),
          s"DPP-referenced build plan must stay protected ($extraConf): $j")
      }
    }
    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024,
        extra = Seq(SQLConf.EXCHANGE_REUSE_ENABLED.key -> "false")) {
      val j = PushPartialAggregationThroughJoin(baseQ).collectFirst { case j: Join => j }.get
      assert(j.right.isInstanceOf[PartialAggregate],
        s"with exchangeReuseEnabled = false, DPP build plan is free to push: $j")
    }

    // 4. SMJ -> opposite BHJ preemption guard: pushing COUNT(comment) narrows `wideFact` from
    //    14.8 MB (> 10 MB) to ~4 MB (< 10 MB), which would statically broadcast `wideFact` and
    //    preempt AQE from broadcasting DPP-protected `largeDim`. Rewrite must be rejected.
    val wideStr = AttributeReference("comment", StringType)()
    val wideColStat = ColumnStat(
      distinctCount = Some(100000), avgLen = Some(50), maxLen = Some(50), nullCount = Some(0))
    val wideFact = StatsTestPlan(
      Seq(fk, wideStr), rowCount = 200000,
      attributeStats = AttributeMap(Seq(fk -> colStat(1000), wideStr -> wideColStat)),
      size = Some(14800000))
    val flipQ = Aggregate(
      Seq(dg), Seq(dg, Alias(count(wideStr), "cnt")()),
      wideFact.where(dpp).join(largeDim, Inner, Some(fk === dk)))
    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024,
        extra = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true")) {
      assert(partialAggs(PushPartialAggregationThroughJoin(flipQ)).isEmpty,
        "pushing probe side into a static BHJ build side must not preempt AQE DPP build side")
    }

    // 5. LeftSemi deduplication respects DPP protection unconditionally when exchange reuse is on.
    val semiQ = bigFact.where(dpp).join(largeDim, LeftSemi, Some(fk === dk))
    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024,
        extra = Seq(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true")) {
      assert(partialAggs(applyPushRules(semiQ)).isEmpty,
        "LeftSemi right side referenced by DPP must stay undeduplicated")
    }
    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024,
        extra = Seq(SQLConf.EXCHANGE_REUSE_ENABLED.key -> "false")) {
      assert(partialAggs(applyPushRules(semiQ)).size === 1,
        "LeftSemi right side with exchangeReuseEnabled = false should deduplicate")
    }
  }

  test("Group-only inner equi-joins push mixed float/collated sides and pull out complex keys") {
    val (fk, dk) = (attr("fk"), attr("dk"))
    // Group-only inner equi-joins go through `tryPushAggThroughJoin` first:
    //  1. Mixed float/collated + exact-Int sides push BOTH sides (previously `tryPushDistinct`
    //     short-circuited after pushing only the Int side and missed the float/collated side).
    //  2. Complex equi-join keys (`UPPER(fs) = ds`) pull out `_pullout = UPPER(fs)` so the
    //     side deduplicates on the join key expression rather than the raw column.
    withPushConf(ratio = 1.0) {
      val dblL = AttributeReference("dbl_l", DoubleType)()
      val intR = AttributeReference("int_r", IntegerType)()
      val colR = AttributeReference("col_r", StringType("UTF8_LCASE"))()
      val mixedGroupOnly = Aggregate(
        Seq(dblL, intR), Seq(dblL, intR),
        statsPlan(rowCount, 16, fk -> Some(colStat(10)), dblL -> Some(colStat(10)))
          .join(statsPlan(rowCount, 16, dk -> Some(colStat(10)), intR -> Some(colStat(10))),
            Inner, Some(fk === dk)))
      val jMixed = PushPartialAggregationThroughJoin(mixedGroupOnly)
        .collectFirst { case j: Join => j }.get
      assert(jMixed.left.isInstanceOf[PartialAggregate] &&
        jMixed.right.isInstanceOf[PartialAggregate],
        s"expected both sides pushed on mixed Double/Int group-only equi-join: $jMixed")

      // Normalized floating-point join key matching a grouping attribute stays on the join
      // (both scalar Double and Struct containing Double), avoiding a duplicate `_pullout_*` key;
      // a complex expression over the float attribute (e.g. `d + 1.0`) still pulls out via Tier 3.
      val (dl, dr) = (AttributeReference("dl", DoubleType)(),
        AttributeReference("dr", DoubleType)())
      val vl = AttributeReference("vl", LongType)()
      val normDl = NormalizeFloatingNumbers.normalize(dl)
      val normDr = NormalizeFloatingNumbers.normalize(dr)
      val fpSameKeyQ = Aggregate(
        Seq(dl), Seq(dl, Alias(sum(vl), "s")()),
        statsPlan(rowCount, 16, dl -> Some(colStat(10)), vl -> None)
          .join(statsPlan(rowCount, 16, dr -> Some(colStat(10))),
            Inner, Some(EqualTo(normDl, normDr))))
      val fpSameKeyJ = PushPartialAggregationThroughJoin(fpSameKeyQ)
        .collectFirst { case j: Join => j }.get
      val fpLeftPa = fpSameKeyJ.left.asInstanceOf[PartialAggregate]
      assert(fpLeftPa.groupingExpressions === Seq(dl))
      assert(fpSameKeyJ.condition.exists(_.exists(_.isInstanceOf[KnownFloatingPointNormalized])))

      val stType = StructType(Seq(StructField("d", DoubleType), StructField("i", IntegerType)))
      val (sl, sr) = (AttributeReference("sl", stType)(), AttributeReference("sr", stType)())
      val stSameKeyQ = Aggregate(
        Seq(sl), Seq(sl, Alias(sum(vl), "s")()),
        statsPlan(rowCount, 16, sl -> Some(colStat(10)), vl -> None)
          .join(statsPlan(rowCount, 16, sr -> Some(colStat(10))), Inner,
            Some(EqualTo(
              NormalizeFloatingNumbers.normalize(sl), NormalizeFloatingNumbers.normalize(sr)))))
      val stSameKeyJ = PushPartialAggregationThroughJoin(stSameKeyQ)
        .collectFirst { case j: Join => j }.get
      assert(stSameKeyJ.left.asInstanceOf[PartialAggregate].groupingExpressions === Seq(sl))

      val fpExprKeyQ = Aggregate(
        Seq(dl), Seq(dl, Alias(sum(vl), "s")()),
        statsPlan(rowCount, 16, dl -> Some(colStat(10)), vl -> None)
          .join(statsPlan(rowCount, 16, dr -> Some(colStat(10))), Inner,
            Some(EqualTo(NormalizeFloatingNumbers.normalize(Add(dl, Literal(1.0))), normDr))))
      val fpExprKeyJ = PushPartialAggregationThroughJoin(fpExprKeyQ)
        .collectFirst { case j: Join => j }.get
      assert(fpExprKeyJ.left.asInstanceOf[PartialAggregate].groupingExpressions.size === 2)

      // Exact Int key cast to Double and wrapped by NormalizeFloatingNumbers still stays on join.
      val il = AttributeReference("il", IntegerType)()
      val castKeyQ = Aggregate(
        Seq(il), Seq(il, Alias(sum(vl), "s")()),
        statsPlan(rowCount, 16, il -> Some(colStat(10)), vl -> None)
          .join(statsPlan(rowCount, 16, dr -> Some(colStat(10))), Inner,
            Some(EqualTo(
              NormalizeFloatingNumbers.normalize(Cast(il, DoubleType)), normDr))))
      val castKeyJ = PushPartialAggregationThroughJoin(castKeyQ)
        .collectFirst { case j: Join => j }.get
      assert(castKeyJ.left.asInstanceOf[PartialAggregate].groupingExpressions === Seq(il))

      val bothNonExact = Aggregate(
        Seq(dblL, colR), Seq(dblL, colR),
        statsPlan(rowCount, 16, fk -> Some(colStat(10)), dblL -> Some(colStat(10)))
          .join(statsPlan(rowCount, 16, dk -> Some(colStat(10)), colR -> Some(colStat(10))),
            Inner, Some(fk === dk)))
      val jBoth = PushPartialAggregationThroughJoin(bothNonExact)
        .collectFirst { case j: Join => j }.get
      assert(jBoth.left.isInstanceOf[PartialAggregate] &&
        jBoth.right.isInstanceOf[PartialAggregate])

      val fs = AttributeReference("fs", StringType)()
      val ds = AttributeReference("ds", StringType)()
      val complexKeyDistinct = Aggregate(
        Seq(fk, dk), Seq(fk, dk),
        statsPlan(rowCount, 16, fk -> Some(colStat(10)), fs -> Some(colStat(10)))
          .join(statsPlan(rowCount, 16, dk -> Some(colStat(10)), ds -> Some(colStat(10))),
            Inner, Some(Upper(fs) === ds)))
      val jComplex = PushPartialAggregationThroughJoin(complexKeyDistinct)
        .collectFirst { case j: Join => j }.get
      assert(jComplex.left.isInstanceOf[PartialAggregate] &&
        jComplex.right.isInstanceOf[PartialAggregate])
      assert(jComplex.left.asInstanceOf[PartialAggregate].child.exists {
        case Project(projList, _) => projList.exists {
          case Alias(Upper(_), name) => name == "_pullout"
          case _ => false
        }
        case _ => false
      })
    }
  }

  test("Duplicate output ExprId dedup, constant alias NDV, and identical-body aliases") {
    val (fk, fv, dk, dg) = (attr("fk"), attr("fv"), attr("dk"), attr("dg"))
    val fact = statsPlan(10000, 16, fk -> Some(colStat(100)), fv -> Some(colStat(1000)))
    val dim = statsPlan(10000, 16, dk -> Some(colStat(100)), dg -> Some(colStat(10)))

    // 1. Duplicate ExprId in `plan.output` (`Project(Seq(dk, dk), dim)`): deduped before CBO
    //    ratio calculation so NDV is 100 (ratio 0.01 <= 0.05), not 100 * 100^0.5 = 1000 (0.10).
    withPushConf(ratio = 0.05) {
      val dupRight = Project(Seq(dk, dk), dim)
      val semi = Join(fact, dupRight, LeftSemi, Some(fk === dk), JoinHint.NONE)
      val optSemi = applyPushRules(semi)
      val pa = optSemi.collectFirst { case p: PartialAggregate => p }
      assert(pa.isDefined && pa.get.groupingExpressions.size === 1,
        s"expected single-key PartialAggregate over duplicate ExprId output: $optSemi")
    }

    // 2. Constant alias in `Project` (`Alias(Literal("s"), "ch")`) contributes NDV = 1 rather
    //    than returning None and forcing reduction ratio to 1.0.
    withPushConf(ratio = 0.05) {
      val chAlias = Alias(Literal("s"), "ch")()
      val taggedFact = Project(Seq(fk, chAlias), fact)
      val taggedDim = Project(Seq(dk), dim)
      val qConst = Aggregate(
        Seq(chAlias.toAttribute),
        Seq(chAlias.toAttribute, Alias(count(1), "cnt")()),
        Join(taggedFact, taggedDim, Inner, Some(fk === dk), JoinHint.NONE))
      val optConst = PushPartialAggregationThroughJoin(qConst)
      val jConst = optConst.collectFirst { case j: Join => j }.get
      assert(jConst.left.isInstanceOf[PartialAggregate],
        s"expected constant alias in Project to resolve with NDV = 1: $optConst")
      assertValidOptimized(qConst, optConst)
    }

    // 3. Two distinct aliases with the same expression body (`UPPER(fs) AS a1, UPPER(fs) AS a2`)
    //    in an intermediate Project above the join are both preserved by `distinctBy(_.exprId)`.
    withPushConf(ratio = 0.5) {
      val fs = AttributeReference("fs", StringType)()
      val strFact = statsPlan(10000, 16, fk -> Some(colStat(100)),
        fs -> Some(colStat(10)), fv -> Some(colStat(1000)))
      val a1 = Alias(Upper(fs), "a1")()
      val a2 = Alias(Upper(fs), "a2")()
      val qDupBody = Aggregate(
        Seq(a1.toAttribute, a2.toAttribute),
        Seq(a1.toAttribute, a2.toAttribute, Alias(sum(fv), "s")()),
        Project(Seq(a1, a2, fv), Join(strFact, dim, Inner, Some(fk === dk), JoinHint.NONE)))
      val optDupBody = PushPartialAggregationThroughJoin(qDupBody)
      assert(partialAggs(optDupBody).size === 2)
      assertValidOptimized(qDupBody, optDupBody)
    }
  }

  test("N-way join tree: 4-way star push to fact scan, buried Q24a dim, subtree fallback & bit") {
    val (fk1, fk2, fk3, fv) = (attr("fk1"), attr("fk2"), attr("fk3"), attr("fv"))
    val (d1k, d1g) = (attr("d1k"), attr("d1g"))
    val (d2k, d2g) = (attr("d2k"), attr("d2g"))
    val (d3k, d3g) = (attr("d3k"), attr("d3g"))

    // 1. 4-way star join `SMJ(BHJ(BHJ(fact, d1), d2), d3)`: `d1` and `d2` are non-expanding PK
    //    broadcast dims. By the Shuffle-Boundary Principle, PartialAggregate stops RIGHT ABOVE
    //    both non-expanding BHJs (directly below `SMJ`'s Exchange), dropping `fk1`/`fk2` in favor
    //    of low-NDV `(d1g, d2g, fk3)`. When a deeper SMJ sits below a non-expanding BHJ
    //    (`SMJ(BHJ(SMJ(fact, bigDim1), smallDim2), bigDim3)`), pushdown descends through the BHJ
    //    to reach the deeper SMJ shuffle boundary.
    val starFact = statsPlan(1000000, 32,
      fk1 -> Some(colStat(10)), fk2 -> Some(colStat(10)),
      fk3 -> Some(colStat(10)), fv -> Some(colStat(1000)))
    val smallDim1 = statsPlan(100, 16, d1k -> Some(colStat(100)), d1g -> Some(colStat(5)))
    val smallDim2 = statsPlan(100, 16, d2k -> Some(colStat(100)), d2g -> Some(colStat(5)))
    val bigDim3 = statsPlan(1000000, 32, d3k -> Some(colStat(1000000)), d3g -> Some(colStat(10)))
    val starQ = starFact
      .join(smallDim1, Inner, Some(fk1 === d1k))
      .join(smallDim2, Inner, Some(fk2 === d2k))
      .join(bigDim3, Inner, Some(fk3 === d3k))
      .groupBy(d1g, d2g, d3g)(
        sum(fv).as("s"),
        AggregateExpression(BitAndAgg(fv), Complete, isDistinct = false).as("ba"),
        AggregateExpression(BitOrAgg(fv), Complete, isDistinct = false).as("bo"))
      .analyze
    withPushConf(ratio = 0.5, broadcastThreshold = 10L * 1024 * 1024) {
      val opt = Optimize.execute(starQ)
      val topJoin = opt.collectFirst { case j: Join => j }.get
      val pas = partialAggs(opt)
      assert(pas.size === 1 && topJoin.left.isInstanceOf[PartialAggregate],
        s"expected PartialAggregate directly above non-expanding BHJ pipeline:\n$opt")
      assert(AttributeSet(pas.head.groupingExpressions) === AttributeSet(Seq(fk3, d1g, d2g)))
      assertValidOptimized(starQ, opt)
      comparePlans(PushPartialAggregationThroughJoin(opt), opt)

      val bigDim1 = statsPlan(1000000, 32, d1k -> Some(colStat(1000000)), d1g -> Some(colStat(5)))
      val deepSmjQ = starFact
        .join(bigDim1, Inner, Some(fk1 === d1k))
        .join(smallDim2, Inner, Some(fk2 === d2k))
        .join(bigDim3, Inner, Some(fk3 === d3k))
        .groupBy(d1g, d2g, d3g)(sum(fv).as("s")).analyze
      val optDeep = Optimize.execute(deepSmjQ)
      val deepPas = partialAggs(optDeep)
      assert(deepPas.size === 1 && deepPas.head.child.collectLeaves() === Seq(starFact),
        s"expected PartialAggregate to descend through BHJ to deeper SMJ leaf:\n$optDeep")
      assertValidOptimized(deepSmjQ, optDeep)

      // A shuffle join hidden inside an inner BHJ's build side is unreachable from the outer BHJ
      // probe side, so the outer non-expanding BHJ must still stop above the BHJ chain.
      val buildSmjR = statsPlan(100, 16, attr("b1k") -> Some(colStat(100)))
      val buildSmj = Join(smallDim1, buildSmjR, Inner, Some(d1k === buildSmjR.output.head),
        JoinHint(Some(HintInfo(Some(SHUFFLE_MERGE))), None))
      val buildSmjQ = starFact
        .join(buildSmj, Inner, Some(fk1 === d1k))
        .join(smallDim2, Inner, Some(fk2 === d2k))
        .join(bigDim3, Inner, Some(fk3 === d3k))
        .groupBy(d1g, d2g, d3g)(sum(fv).as("s")).analyze
      val optBuildSmj = Optimize.execute(buildSmjQ)
      val buildSmjTop = optBuildSmj.collectFirst { case j: Join => j }.get
      assert(buildSmjTop.left.isInstanceOf[PartialAggregate],
        s"SMJ inside BHJ build side must not trigger descent through outer BHJ:\n$optBuildSmj")
      assert(AttributeSet(buildSmjTop.left.asInstanceOf[PartialAggregate].groupingExpressions) ===
        AttributeSet(Seq(fk3, d1g, d2g)))
      assertValidOptimized(buildSmjQ, optBuildSmj)

      // Top-level non-expanding BHJ wrapping a deeper SMJ on its probe side descends through the
      // top BHJ to push below the SMJ, without pushing into the BHJ build side.
      val topBhjOverSmjQ = starFact
        .join(bigDim1, Inner, Some(fk1 === d1k))
        .join(smallDim2, Inner, Some(fk2 === d2k))
        .groupBy(d1g, d2g)(sum(fv).as("s")).analyze
      val optTopBhj = Optimize.execute(topBhjOverSmjQ)
      val topBhjPas = partialAggs(optTopBhj)
      assert(topBhjPas.size === 1 && topBhjPas.head.child.collectLeaves() === Seq(starFact),
        s"expected pushdown through top-level non-expanding BHJ into deeper SMJ:\n$optTopBhj")
      assertValidOptimized(topBhjOverSmjQ, optTopBhj)

      // When descending through a non-expanding BHJ into a deeper SMJ fails to push either SMJ
      // child, `canStopHere = false` refuses to stop directly beneath the BHJ and falls back to
      // placing PartialAggregate ABOVE the BHJ (directly below the outer SMJ).
      val uniqueFk1Fact = statsPlan(1000000, 32,
        fk1 -> Some(colStat(1000000)), fk2 -> Some(colStat(10)),
        fk3 -> Some(colStat(10)), fv -> Some(colStat(1000)))
      val fallbackAboveBhjQ = uniqueFk1Fact
        .join(bigDim1, Inner, Some(fk1 === d1k))
        .join(smallDim2, Inner, Some(fk2 === d2k))
        .join(bigDim3, Inner, Some(fk3 === d3k))
        .groupBy(d1g, d2g, d3g)(sum(fv).as("s")).analyze
      val optFallbackBhj = Optimize.execute(fallbackAboveBhjQ)
      val fallbackTop = optFallbackBhj.collectFirst { case j: Join => j }.get
      assert(fallbackTop.left.isInstanceOf[PartialAggregate],
        s"failed deeper SMJ push must fall back above enclosing BHJ:\n$optFallbackBhj")
      assert(AttributeSet(fallbackTop.left.asInstanceOf[PartialAggregate].groupingExpressions) ===
        AttributeSet(Seq(fk3, d1g, d2g)))
      assertValidOptimized(fallbackAboveBhjQ, optFallbackBhj)

      // Q24a branch-2: capping `smallStore`'s combined NDV by its 40-row `originMaxRows` brings
      // `BHJ(smallStore, bigAddr)` to ratio 0.40 <= 0.5 so PartialAggregate lands right ABOVE the
      // BHJ (hashing only 5k post-filter rows instead of 1M rows of `bigAddr`); at a tighter
      // threshold (0.3), stopping at the non-expanding BHJ boundary refuses to descend below it.
      val (sSk, sZip, sName) = (attr("sSk"), attr("sZip"), attr("sName"))
      val (caZip, caState) = (attr("caZip"), attr("caState"))
      val (ssSk, ssV) = (attr("ssSk"), attr("ssV"))
      val smallStore = statsPlan(40, 16,
        sSk -> Some(colStat(40)), sZip -> Some(colStat(40)), sName -> Some(colStat(40)))
      val bigAddr = statsPlan(1000000, 16,
        caZip -> Some(colStat(8000)), caState -> Some(colStat(50)))
      val ssUnique = statsPlan(1000000, 24,
        ssSk -> Some(colStat(40)), ssV -> Some(colStat(1000000)))
      val q24Branch2 = ssUnique
        .join(smallStore.join(bigAddr, Inner, Some(sZip === caZip)), Inner, Some(ssSk === sSk))
        .groupBy(ssV, sName, caState)(sum(ssV).as("netpaid")).analyze
      val optQ24B2 = Optimize.execute(q24Branch2)
      val q24B2Join = optQ24B2.collectFirst { case j: Join => j }.get
      assert(q24B2Join.right.isInstanceOf[PartialAggregate],
        s"expected PartialAggregate above BHJ(smallStore, bigAddr) at ratio 0.5:\n$optQ24B2")
      assertValidOptimized(q24Branch2, optQ24B2)

      withPushConf(ratio = 0.3, broadcastThreshold = 10L * 1024 * 1024) {
        val optNoDescend = Optimize.execute(q24Branch2)
        assert(partialAggs(optNoDescend).isEmpty,
          s"must not descend below non-expanding BHJ when wrapping BHJ fails CBO:\n$optNoDescend")
      }

      // Q23a/Q38/Q67a pattern: `SMJ(BHJ(store_sales, date_dim), item)` grouped by `(i_sk, d_date)`.
      // Above `BHJ(date_dim)`, cross-leaf NDV `200k * 1461 > 230M` yields ratio 1.0 (no reduction).
      // Stopping at the non-expanding BHJ boundary prevents descending onto `store_sales` where
      // same-leaf backoff on `(ss_item_sk, ss_date_sk)` would compute a misleading ratio 0.03.
      val (ssItem, ssDate) = (attr("ssItem"), attr("ssDate"))
      val (ddSk, ddDate) = (attr("ddSk"), attr("ddDate"))
      val (itSk, itDesc) = (attr("itSk"), attr("itDesc"))
      val ssBig = statsPlan(288000000, 16,
        ssItem -> Some(colStat(206807)), ssDate -> Some(colStat(1781)))
      val ddFiltered = statsPlan(1461, 16,
        ddSk -> Some(colStat(1461)), ddDate -> Some(colStat(1461)))
      val itemBig = statsPlan(204000, 128,
        itSk -> Some(colStat(204000)), itDesc -> Some(colStat(204000)))
      val q23Pattern = ssBig
        .join(ddFiltered, Inner, Some(ssDate === ddSk))
        .join(itemBig, Inner, Some(ssItem === itSk))
        .groupBy(itSk, itDesc, ddDate)(count(Literal(1)).as("cnt")).analyze
      val optQ23 = Optimize.execute(q23Pattern)
      assert(partialAggs(optQ23).isEmpty,
        s"must not push PartialAggregate below non-expanding BHJ(date_dim):\n$optQ23")
    }

    // 2. Q24a-style M:N dimension table buried BELOW the top join (`(fact JOIN addr) JOIN item`):
    //    `addr` is NOT a direct child of the top join, yet N-way pushdown still pushes
    //    `PartialAggregate([ak, ag], [partial_count(1)])` directly onto `addr`!
    val (afK, afI, afV) = (attr("afK"), attr("afI"), attr("afV"))
    val (adK, adG) = (attr("adK"), attr("adG"))
    val (itK, itG) = (attr("itK"), attr("itG"))
    val uniqueFact = statsPlan(10000, 24,
      afK -> Some(colStat(10000)), afI -> Some(colStat(10000)), afV -> Some(colStat(10000)))
    val mnAddr = statsPlan(100000, 16, adK -> Some(colStat(100)), adG -> Some(colStat(10)))
    val uniqueItem = statsPlan(10000, 16, itK -> Some(colStat(10000)), itG -> Some(colStat(10)))
    val buriedQ = uniqueFact
      .join(mnAddr, Inner, Some(afK === adK))
      .join(uniqueItem, Inner, Some(afI === itK))
      .groupBy(afV, adG, itG)(sum(afV).as("s")).analyze
    withPushConf(ratio = 0.5) {
      val opt = Optimize.execute(buriedQ)
      val pas = partialAggs(opt)
      assert(pas.size === 1 && pas.head.child.collectLeaves() === Seq(mnAddr),
        s"expected buried M:N addr to push below inner join:\n$opt")
      assertValidOptimized(buriedQ, opt)
    }

    // 3. Intermediate subtree fallback: `fact` alone has ratio 1.0 on `(k1, k2)`, `d1` alone has
    //    ratio 1.0 on `(d1k, d1g)`, yet after joining on `k1 = d1k` (dropping `k1`),
    //    `(fact JOIN d1)` shrinks on `(d1g, k2)` -> PartialAggregate lands on `(fact JOIN d1)`.
    val (sk1, sk2, sv) = (attr("sk1"), attr("sk2"), attr("sv"))
    val (sd1k, sd1g) = (attr("sd1k"), attr("sd1g"))
    val (sd2k, sd2g) = (attr("sd2k"), attr("sd2g"))
    val highKeyFact = statsPlan(10000, 24,
      sk1 -> Some(colStat(10000)), sk2 -> Some(colStat(10)), sv -> Some(colStat(10000)))
    val pkDim1 = statsPlan(10000, 16, sd1k -> Some(colStat(10000)), sd1g -> Some(colStat(5)))
    val pkDim2 = statsPlan(10000, 16, sd2k -> Some(colStat(10000)), sd2g -> Some(colStat(10)))
    val fallbackQ = highKeyFact
      .join(pkDim1, Inner, Some(sk1 === sd1k))
      .join(pkDim2, Inner, Some(sk2 === sd2k))
      .groupBy(sd1g, sd2g)(sum(sv).as("s")).analyze
    withPushConf(ratio = 0.5) {
      val opt = Optimize.execute(fallbackQ)
      val pas = partialAggs(opt)
      assert(pas.size === 1 && pas.head.child.exists(_.isInstanceOf[Join]),
        s"expected intermediate subtree PartialAggregate on (fact JOIN d1):\n$opt")
      assertValidOptimized(fallbackQ, opt)
    }

    // 4. All 3 leaves pushed simultaneously with chained multiplicities, plus complex join key on
    //    a deep leaf flowing up through intermediate Project to the top join.
    val (tk1, tk2, tv) = (attr("tk1"), attr("tk2"), attr("tv"))
    val tfs = AttributeReference("tfs", StringType)()
    val (td1k, td1g) = (attr("td1k"), attr("td1g"))
    val td2s = AttributeReference("td2s", StringType)()
    val td2g = attr("td2g")
    val t1 = statsPlan(10000, 32, tk1 -> Some(colStat(10)), tfs -> Some(colStat(10)),
      tv -> Some(colStat(1000)))
    val t2 = statsPlan(10000, 16, td1k -> Some(colStat(10)), td1g -> Some(colStat(5)))
    val t3 = statsPlan(10000, 16, td2s -> Some(colStat(10)), td2g -> Some(colStat(5)))
    val all3Q = t1
      .join(t2, Inner, Some(tk1 === td1k))
      .join(t3, Inner, Some(Upper(tfs) === td2s))
      .groupBy(td1g, td2g)(sum(tv).as("s"), count(1).as("cnt")).analyze
    withPushConf(ratio = 0.5) {
      val opt = Optimize.execute(all3Q)
      assert(partialAggs(opt).size === 3, s"expected all 3 leaves pushed:\n$opt")
      assertValidOptimized(all3Q, opt)
      comparePlans(PushPartialAggregationThroughJoin(opt), opt)
    }
  }

  test("Preserved-side pushdown through LeftOuter, RightOuter, LeftSemi, and LeftAnti equi-joins") {
    withPushConf(ratio = 1.0) {
      // 1. LeftOuter: pushes preserved left side only, never null-supplied right side.
      val qLo = testRelation1.join(testRelation2, LeftOuter, Some($"a" === $"x"))
        .groupBy($"y")(sum($"c").as("sc"), sum($"z").as("sz"), count(1).as("cnt")).analyze
      val optLo = Optimize.execute(qLo)
      val jLo = optLo.collectFirst { case j: Join => j }.get
      assert(jLo.left.isInstanceOf[PartialAggregate] && !jLo.right.isInstanceOf[PartialAggregate])
      assertValidOptimized(qLo, optLo)
      comparePlans(PushPartialAggregationThroughJoin(optLo), optLo)

      // 2. RightOuter: pushes preserved right side only, never null-supplied left side.
      val qRo = testRelation1.join(testRelation2, RightOuter, Some($"a" === $"x"))
        .groupBy($"b")(sum($"c").as("sc"), sum($"z").as("sz"), count(1).as("cnt")).analyze
      val optRo = Optimize.execute(qRo)
      val jRo = optRo.collectFirst { case j: Join => j }.get
      assert(!jRo.left.isInstanceOf[PartialAggregate] && jRo.right.isInstanceOf[PartialAggregate])
      assertValidOptimized(qRo, optRo)
      comparePlans(PushPartialAggregationThroughJoin(optRo), optRo)

      // 3. LeftSemi and LeftAnti: single pass pushes SUM/COUNT onto left preserved side AND
      //    deduplicates right side simultaneously, and is strictly idempotent.
      Seq(LeftSemi, LeftAnti).foreach { jt =>
        val qSemi = testRelation1.join(testRelation2, jt, Some($"a" === $"x"))
          .groupBy($"b")(sum($"c").as("sc"), count(1).as("cnt")).analyze
        val optSemi = Optimize.execute(qSemi)
        val jSemi = optSemi.collectFirst { case j: Join => j }.get
        assert(jSemi.left.isInstanceOf[PartialAggregate] &&
          jSemi.right.isInstanceOf[PartialAggregate],
          s"expected both left (agg) and right (dedup) pushed for $jt:\n$optSemi")
        assert(jSemi.right.asInstanceOf[PartialAggregate].aggregateExpressions.isEmpty)
        assertValidOptimized(qSemi, optSemi)
        comparePlans(applyPushRules(optSemi), optSemi)
      }
    }
  }

  // ===============================================================================================
  // Set-context partial deduplication (LeftSemi/LeftAnti and DISTINCT joins)
  // ===============================================================================================

  private val dedupRel1 = statsPlan(rowCount, 12,
    attr("a") -> Some(colStat(10)), attr("b") -> Some(colStat(10)), attr("c") -> Some(colStat(10)))
  private val dedupRel2 = statsPlan(rowCount, 12,
    attr("x") -> Some(colStat(10)), attr("y") -> Some(colStat(10)), attr("z") -> Some(colStat(10)))

  test("Deduplicate the right side of left semi/anti join") {
    withPushConf(ratio = 0.5) {
      Seq(LeftSemi, LeftAnti).foreach { joinType =>
        val originalQuery = dedupRel1
          .join(dedupRel2, joinType = joinType, condition = Some($"a" === $"x"))
          .analyze

        val prunedRight = dedupRel2.select($"x")
        val correctRight = PartialAggregate(Seq($"x"), Nil, Nil, prunedRight).as("r")
        val correctAnswer = EliminateSubqueryAliases(dedupRel1.join(correctRight,
          joinType = joinType, condition = Some($"a" === $"x")).analyze)

        val optimized = Optimize.execute(originalQuery)
        comparePlans(optimized, correctAnswer)
        comparePlans(applyPushRules(optimized), optimized)
      }
    }
  }

  test("Deduplicate join children under distinct-only and all-DISTINCT aggregates") {
    withPushConf(ratio = 0.5) {
      Seq(Inner, LeftOuter, RightOuter, FullOuter, Cross).foreach { joinType =>
        val cond = if (joinType == Cross) None else Some($"a" === $"x")
        val q = dedupRel1.join(dedupRel2, joinType, cond)
          .groupBy($"b", $"y")($"b", $"y").analyze
        val opt = Optimize.execute(q)
        val pas = partialAggs(opt)
        assert(pas.size === 2 && pas.forall(_.aggregateExpressions.isEmpty))
        comparePlans(applyPushRules(opt), opt)
      }

      // Cross join with empty right output: only left side is deduplicated.
      val crossEmptyRight = dedupRel1.join(dedupRel2, Cross, None)
        .groupBy($"b")($"b").analyze
      val joinNode = Optimize.execute(crossEmptyRight).collectFirst { case j: Join => j }.get
      assert(joinNode.left.isInstanceOf[PartialAggregate])
      assert(!joinNode.right.isInstanceOf[PartialAggregate])

      // All-DISTINCT aggregate deduplicates both join children.
      val allDistinct = dedupRel1.join(dedupRel2, LeftOuter, Some($"a" === $"x"))
        .groupBy($"y")(countDistinct($"c").as("cd")).analyze
      assert(partialAggs(Optimize.execute(allDistinct)).size === 2)

      // Q95-style LeftSemi whose right child is an Inner Join tree: Set-context N-way recursion
      // pushes group-only PartialAggregate directly onto both inner leaves before the inner join.
      val t3 = statsPlan(rowCount, 12,
        attr("p") -> Some(colStat(10)), attr("q") -> Some(colStat(10)))
      val semiJoinTree = dedupRel1.join(
        dedupRel2.join(t3, Inner, Some($"x" === $"p")).select($"x"),
        LeftSemi, Some($"a" === $"x")).analyze
      val optTree = Optimize.execute(semiJoinTree)
      val treePas = partialAggs(optTree)
      assert(treePas.size === 2 && treePas.forall(_.child.collectLeaves().size === 1),
        s"expected both inner leaves deduplicated before inner join:\n$optTree")
      comparePlans(applyPushRules(optTree), optTree)
    }
  }

  test("Do not deduplicate if right side is already an aggregate") {
    withPushConf(ratio = 1.0) {
      Seq(LeftSemi, LeftAnti).foreach { joinType =>
        val originalQuery = dedupRel1
          .join(dedupRel2.groupBy($"x", $"y")($"x", $"y"), joinType = joinType,
            condition = Some($"a" === $"x"))
          .analyze

        comparePlans(Optimize.execute(originalQuery),
          CollapseProject(ColumnPruning(originalQuery)))
      }
    }
  }

  test("Do not deduplicate if right side output is empty") {
    withPushConf(ratio = 1.0) {
      Seq(LeftSemi, LeftAnti).foreach { joinType =>
        val originalQuery = dedupRel1
          .join(dedupRel2, joinType = joinType, condition = None)
          .analyze

        comparePlans(Optimize.execute(originalQuery),
          CollapseProject(ColumnPruning(originalQuery)))
      }
    }
  }

  test("Do not deduplicate a non-binary-collation column") {
    withPushConf(ratio = 1.0) {
      val left = statsPlan(rowCount, 16,
        attr("p") -> Some(colStat(10)),
        AttributeReference("q", StringType("UTF8_LCASE"))() -> Some(colStat(10)))
      val right = statsPlan(rowCount, 16,
        attr("x") -> Some(colStat(10)),
        AttributeReference("s", StringType("UTF8_LCASE"))() -> Some(colStat(10)))
      Seq(LeftSemi, LeftAnti).foreach { joinType =>
        val originalQuery = left
          .join(right, joinType = joinType, condition = Some($"p" === $"x" && $"q" === $"s"))
          .analyze

        comparePlans(Optimize.execute(originalQuery),
          CollapseProject(ColumnPruning(originalQuery)))
      }
    }
  }

  test("Do not deduplicate non-orderable or floating-point columns") {
    withPushConf(ratio = 1.0) {
      val mapRight = statsPlan(rowCount, 16,
        attr("x") -> Some(colStat(10)),
        AttributeReference("m", MapType(StringType, IntegerType))() -> Some(colStat(10)))
      val variantRight = statsPlan(rowCount, 16,
        attr("x") -> Some(colStat(10)),
        AttributeReference("v", VariantType)() -> Some(colStat(10)))
      val doubleRight = statsPlan(rowCount, 16,
        attr("x") -> Some(colStat(10)),
        AttributeReference("d", DoubleType)() -> Some(colStat(10)))
      Seq(
        (mapRight, $"a" === $"x" && EqualTo($"b", Size($"m"))),
        (variantRight, $"a" === $"x" && EqualTo($"b", If($"v".isNull, Literal(0), Literal(1)))),
        (doubleRight, $"a" === $"x" && $"b".cast(DoubleType) > $"d")
      ).foreach { case (right, cond) =>
        Seq(LeftSemi, LeftAnti).foreach { joinType =>
          val originalQuery = dedupRel1
            .join(right, joinType = joinType, condition = Some(cond))
            .analyze

          val optimized = Optimize.execute(originalQuery)
          assert(!optimized.exists(_.isInstanceOf[PartialAggregate]),
            s"expected no PartialAggregate for ${right.output}, got:\n$optimized")
        }
      }
    }
  }

  test("Do not deduplicate with a non-deterministic join condition") {
    withPushConf(ratio = 1.0) {
      val a = dedupRel1.output.head
      val x = dedupRel2.output.head
      Seq(LeftSemi, LeftAnti).foreach { joinType =>
        val originalQuery = Join(
          dedupRel1, dedupRel2, joinType,
          Some((a === x) && (Rand(1L) > 0.5)), JoinHint.NONE)

        assert(applyPushRules(originalQuery) === originalQuery)
      }
    }
  }

  test("Do not deduplicate across a streaming join") {
    withPushConf(ratio = 1.0) {
      Seq(LeftSemi, LeftAnti).foreach { joinType =>
        val streamingRight = LocalRelation(dedupRel2.output, isStreaming = true)
        val originalQuery = dedupRel1
          .join(streamingRight, joinType = joinType, condition = Some($"a" === $"x"))
          .analyze

        comparePlans(Optimize.execute(originalQuery),
          CollapseProject(ColumnPruning(originalQuery)))
      }
    }
  }

  test("Do not deduplicate if right side can be planned as a broadcast hash join") {
    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024) {
      Seq(LeftSemi, LeftAnti).foreach { joinType =>
        val originalQuery = dedupRel1
          .join(dedupRel2, joinType = joinType, condition = Some($"a" === $"x"))
          .analyze

        comparePlans(Optimize.execute(originalQuery),
          CollapseProject(ColumnPruning(originalQuery)))
      }
    }
  }

  test("CBO gating, disabled/non-semi joins, UDT, and useHashAggregation guard") {
    val lk = attr("lk")
    val rk = attr("rk")
    val left = statsPlan(1000, 12, lk -> Some(colStat(1000)))
    val lowNdvRight = statsPlan(1000, 12, rk -> Some(colStat(100)))
    val highNdvRight = statsPlan(1000, 12, rk -> Some(colStat(800)))

    withPushConf(ratio = 0.5) {
      Seq(LeftSemi, LeftAnti).foreach { joinType =>
        val lowPlan = left.join(lowNdvRight, joinType, Some(lk === rk)).analyze
        assert(Optimize.execute(lowPlan).exists(_.isInstanceOf[PartialAggregate]))

        val highPlan = left.join(highNdvRight, joinType, Some(lk === rk)).analyze
        assert(!Optimize.execute(highPlan).exists(_.isInstanceOf[PartialAggregate]))
      }
      Seq(Inner, LeftOuter).foreach { joinType =>
        val nonSemi = left.join(lowNdvRight, joinType, Some(lk === rk)).analyze
        assert(!Optimize.execute(nonSemi).exists(_.isInstanceOf[PartialAggregate]))
      }
    }

    withPushConf(ratio = 0.0) {
      val lowPlan = left.join(lowNdvRight, LeftSemi, Some(lk === rk)).analyze
      assert(!Optimize.execute(lowPlan).exists(_.isInstanceOf[PartialAggregate]))
    }
    withPushConf(ratio = 0.5, extra = Seq(SQLConf.USE_HASH_AGG.key -> "false")) {
      val lowPlan = left.join(lowNdvRight, LeftSemi, Some(lk === rk)).analyze
      assert(!Optimize.execute(lowPlan).exists(_.isInstanceOf[PartialAggregate]))
    }

    withPushConf(ratio = 1.0) {
      val udtAttr = AttributeReference("u", new TestUDT.MyDenseVectorUDT())()
      val udtRight = statsPlan(rowCount, 16, attr("x") -> Some(colStat(10)),
        udtAttr -> Some(colStat(10)))
      val udtPlan = dedupRel1
        .join(udtRight, LeftSemi,
          Some($"a" === $"x" && EqualTo($"b", If(udtAttr.isNull, Literal(0), Literal(1)))))
        .analyze
      assert(!Optimize.execute(udtPlan).exists(_.isInstanceOf[PartialAggregate]))
    }
  }

  test("Defer rewriting plans rooted at Subquery and rewrite semi/anti inside subqueries") {
    withPushConf(ratio = 0.5) {
      val semiJoin = dedupRel1
        .join(dedupRel2.select($"x"), LeftSemi, Some($"a" === $"x")).analyze

      val wrapped = Subquery(semiJoin, correlated = false)
      assert(applyPushRules(wrapped) === wrapped)

      val direct = applyPushRules(semiJoin)
      assert(direct.exists(_.isInstanceOf[PartialAggregate]))

      val subAgg = semiJoin.groupBy()(count(1).as("c")).analyze
      val outer = Filter(ScalarSubquery(subAgg) > 0L, LocalRelation($"k".int))
      val optOuter = applyPushRules(outer)
      assert(optOuter.subqueriesAll.exists(_.exists(_.isInstanceOf[PartialAggregate])))

      val distinctRight = Distinct(dedupRel2.select($"x"))
      val qDistinctRight = dedupRel1
        .join(distinctRight, LeftSemi, Some($"a" === $"x")).analyze
      assert(!applyPushRules(qDistinctRight)
        .exists(_.isInstanceOf[PartialAggregate]))

      val xAttr = dedupRel2.output.head
      val projOverPa = Project(Seq(xAttr.as("x2")),
        PartialAggregate(Seq(xAttr), Nil, Nil, dedupRel2.select(xAttr)))
      val qProjOverPa = Join(
        dedupRel1, projOverPa, LeftSemi,
        Some(dedupRel1.output.head === projOverPa.output.head), JoinHint.NONE)
      assert(applyPushRules(qProjOverPa) === qProjOverPa)
    }
  }

  test("Missing stats: 1-level Multiset and Set pushdown at ratio < 1.0 and 1.0") {
    val noStat1 = LocalRelation($"a".int, $"b".int, $"c".int)
    val noStat2 = LocalRelation($"x".int, $"y".int, $"z".int)
    val noStat3 = LocalRelation($"p".int, $"q".int)

    val qSameKey = noStat1.join(noStat2, Inner, Some($"a" === $"x"))
      .groupBy($"a")(sum($"c").as("s")).analyze
    val qExtraKey = noStat1.join(noStat2, Inner, Some($"a" === $"x"))
      .groupBy($"b")(sum($"c").as("s")).analyze
    val qGlobal = noStat1.join(noStat2, Inner, Some($"a" === $"x"))
      .groupBy()(sum($"c").as("s")).analyze
    val qCountStar = noStat1.join(noStat2, Inner, Some($"a" === $"x"))
      .groupBy($"a")(count(Literal(1)).as("cnt")).analyze
    val qNestedDiffKey = noStat1.join(noStat2, Inner, Some($"a" === $"x"))
      .join(noStat3, Inner, Some($"b" === $"p"))
      .groupBy($"b")(sum($"c").as("s")).analyze
    val qSemiNested = noStat1.join(
      noStat2.join(noStat3, Inner, Some($"y" === $"p")), LeftSemi, Some($"a" === $"x")).analyze
    val qDistinctNested = noStat1.join(noStat2, Inner, Some($"a" === $"x"))
      .join(noStat3, LeftOuter, Some($"b" === $"p"))
      .groupBy($"b", $"q")($"b", $"q").analyze

    // 1. `ratio < 1.0` (0.5): pushes 1 top-level shuffle ONLY on sole aggregate-owning Multiset
    //    sides and Set deduplication; skips non-aggregate multiplicity sides (including
    //    column-free COUNT(*)-only) and nested join recursion.
    withPushConf(ratio = 0.5) {
      Seq(qSameKey, qExtraKey, qGlobal).foreach { q =>
        val opt = Optimize.execute(q)
        val j = opt.collectFirst { case join: Join => join }.get
        assert(j.left.isInstanceOf[PartialAggregate] && !j.right.isInstanceOf[PartialAggregate],
          s"expected single-sided left push at ratio 0.5:\n$opt")
        assertValidOptimized(q, opt)
      }
      assert(partialAggs(Optimize.execute(qCountStar)).isEmpty)

      // Missing-stats 1-level pushdown stops directly below the top shuffle boundary without
      // recursing into deeper joins.
      val optDiff05 = Optimize.execute(qNestedDiffKey)
      val topDiff05 = optDiff05.collectFirst { case j: Join => j }.get
      assert(topDiff05.left.isInstanceOf[PartialAggregate] &&
        !topDiff05.right.isInstanceOf[PartialAggregate] &&
        topDiff05.left.asInstanceOf[PartialAggregate].child.exists(_.isInstanceOf[Join]) &&
        partialAggs(topDiff05.left.asInstanceOf[PartialAggregate].child).isEmpty,
        s"expected 1-level aggregate-owning push at ratio 0.5:\n$optDiff05")
      assertValidOptimized(qNestedDiffKey, optDiff05)

      val jSemi05 = Optimize.execute(qSemiNested).collectFirst { case j: Join => j }.get
      assert(jSemi05.right.isInstanceOf[PartialAggregate] &&
        partialAggs(jSemi05.right.asInstanceOf[PartialAggregate].child).isEmpty)
      val jDist05 = Optimize.execute(qDistinctNested).collectFirst { case j: Join => j }.get
      assert(jDist05.left.isInstanceOf[PartialAggregate] &&
        jDist05.right.isInstanceOf[PartialAggregate] &&
        partialAggs(jDist05.left.asInstanceOf[PartialAggregate].child).isEmpty)
      Seq(LeftSemi, LeftAnti).foreach { jt =>
        val semiLeaf = noStat1.join(noStat2, jt, Some($"a" === $"x")).analyze
        val jLeaf = Optimize.execute(semiLeaf).collectFirst { case j: Join => j }.get
        assert(!jLeaf.left.isInstanceOf[PartialAggregate] &&
          jLeaf.right.isInstanceOf[PartialAggregate])
      }

      // Distinct-only Inner join with mixed stats or Double grouping column pushes BOTH sides.
      val (sk, sg) = (attr("sk"), attr("sg"))
      val statsLeft = statsPlan(rowCount, 16, sk -> Some(colStat(10)), sg -> Some(colStat(10)))
      val qDistinctInnerMixed = statsLeft.join(noStat2, Inner, Some(sk === $"x"))
        .groupBy(sg, $"y")(sg, $"y").analyze
      val jDistInnerMixed =
        Optimize.execute(qDistinctInnerMixed).collectFirst { case j: Join => j }.get
      assert(jDistInnerMixed.left.isInstanceOf[PartialAggregate] &&
        jDistInnerMixed.right.isInstanceOf[PartialAggregate])
      val noStatDbl = LocalRelation($"dk".int, $"dd".double)
      val qDistinctInnerDbl = noStatDbl.join(noStat2, Inner, Some($"dk" === $"x"))
        .groupBy($"dd", $"y")($"dd", $"y").analyze
      val jDistInnerDbl =
        Optimize.execute(qDistinctInnerDbl).collectFirst { case j: Join => j }.get
      assert(jDistInnerDbl.left.isInstanceOf[PartialAggregate] &&
        jDistInnerDbl.right.isInstanceOf[PartialAggregate])
    }

    // 2. `ratio == 1.0`: pushes 1 top-level shuffle on BOTH Multiset sides (including
    //    `partial_count(1)` and `COUNT(*)`-only) and 1 level of Set deduplication without
    //    recursing deeper into nested joins.
    withPushConf(ratio = 1.0) {
      Seq(qSameKey, qExtraKey, qGlobal, qCountStar).foreach { q =>
        val opt = Optimize.execute(q)
        val j = opt.collectFirst { case join: Join => join }.get
        assert(j.left.isInstanceOf[PartialAggregate] && j.right.isInstanceOf[PartialAggregate],
          s"expected both sides pushed one level at ratio 1.0:\n$opt")
        assertValidOptimized(q, opt)
      }

      val optDiff10 = Optimize.execute(qNestedDiffKey)
      val topDiff10 = optDiff10.collectFirst { case j: Join => j }.get
      assert(topDiff10.left.isInstanceOf[PartialAggregate] &&
        topDiff10.right.isInstanceOf[PartialAggregate] &&
        topDiff10.left.asInstanceOf[PartialAggregate].child.exists(_.isInstanceOf[Join]) &&
        partialAggs(topDiff10.left.asInstanceOf[PartialAggregate].child).isEmpty,
        s"must not recurse deeper into nested join without stats:\n$optDiff10")
      assertValidOptimized(qNestedDiffKey, optDiff10)

      val jSemi10 = Optimize.execute(qSemiNested).collectFirst { case j: Join => j }.get
      assert(jSemi10.right.isInstanceOf[PartialAggregate] &&
        partialAggs(jSemi10.right.asInstanceOf[PartialAggregate].child).isEmpty)
      val jDist10 = Optimize.execute(qDistinctNested).collectFirst { case j: Join => j }.get
      assert(jDist10.left.isInstanceOf[PartialAggregate] &&
        jDist10.right.isInstanceOf[PartialAggregate] &&
        partialAggs(jDist10.left.asInstanceOf[PartialAggregate].child).isEmpty)
      Seq(LeftSemi, LeftAnti).foreach { jt =>
        val semiLeaf = noStat1.join(noStat2, jt, Some($"a" === $"x")).analyze
        val jLeaf = Optimize.execute(semiLeaf).collectFirst { case j: Join => j }.get
        assert(!jLeaf.left.isInstanceOf[PartialAggregate] &&
          jLeaf.right.isInstanceOf[PartialAggregate])
      }
    }
  }

  test("Missing stats: descend through top-level BHJ to first SMJ, and push above BHJ under SMJ") {
    val bigNoStat1 = statsPlan(1000000, 32, attr("f1") -> None, attr("f2") -> None,
      attr("fv") -> None)
    val bigNoStat2 = statsPlan(1000000, 32, attr("d1") -> None)
    val smallDimNoStat = statsPlan(100, 16, attr("s1") -> None, attr("sg") -> None)

    // Top-level non-expanding BHJ wrapping an inner SMJ (e.g. TPC-DS Q24a without stats):
    // pipelined BHJs do not consume the 1-shuffle-level budget, so the first SMJ pushes 1 side
    // (aggregate-owning) at ratio < 1.0 and BOTH sides at ratio == 1.0.
    val qTopBhjNoStat = bigNoStat1
      .join(bigNoStat2, Inner, Some(bigNoStat1.output(0) === bigNoStat2.output(0)))
      .join(smallDimNoStat, Inner, Some(bigNoStat1.output(1) === smallDimNoStat.output(0)))
      .groupBy(smallDimNoStat.output(1))(sum(bigNoStat1.output(2)).as("s")).analyze
    // Top-level SMJ above a non-expanding BHJ pipeline (star-join shape): pushes directly above
    // the BHJ (right below the top SMJ's Exchange) without stats.
    val qTopSmjOverBhjNoStat = bigNoStat1
      .join(smallDimNoStat, Inner, Some(bigNoStat1.output(1) === smallDimNoStat.output(0)))
      .join(bigNoStat2, Inner, Some(bigNoStat1.output(0) === bigNoStat2.output(0)))
      .groupBy(smallDimNoStat.output(1))(sum(bigNoStat1.output(2)).as("s")).analyze

    withPushConf(ratio = 0.5, broadcastThreshold = 10L * 1024 * 1024,
        extra = Seq(SQLConf.CBO_ENABLED.key -> "false")) {
      val optTopBhj = Optimize.execute(qTopBhjNoStat)
      val topBhj = optTopBhj.collectFirst { case j: Join => j }.get
      val innerSmj = topBhj.left.collectFirst { case j: Join => j }.get
      assert(!topBhj.left.isInstanceOf[PartialAggregate] &&
        !topBhj.right.isInstanceOf[PartialAggregate] &&
        innerSmj.left.isInstanceOf[PartialAggregate] &&
        !innerSmj.right.isInstanceOf[PartialAggregate],
        s"expected aggregate-owning SMJ child only through top BHJ at ratio 0.5:\n$optTopBhj")
      assertValidOptimized(qTopBhjNoStat, optTopBhj)

      val optTopSmj = Optimize.execute(qTopSmjOverBhjNoStat)
      val topSmj = optTopSmj.collectFirst { case j: Join => j }.get
      assert(topSmj.left.isInstanceOf[PartialAggregate] &&
        !topSmj.right.isInstanceOf[PartialAggregate] &&
        topSmj.left.asInstanceOf[PartialAggregate].child.exists(_.isInstanceOf[Join]) &&
        partialAggs(topSmj.left.asInstanceOf[PartialAggregate].child).isEmpty,
        s"expected 1-level push above BHJ under top SMJ at ratio 0.5:\n$optTopSmj")
      assertValidOptimized(qTopSmjOverBhjNoStat, optTopSmj)
    }

    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024,
        extra = Seq(SQLConf.CBO_ENABLED.key -> "false")) {
      val optTopBhj = Optimize.execute(qTopBhjNoStat)
      val topBhj = optTopBhj.collectFirst { case j: Join => j }.get
      val innerSmj = topBhj.left.collectFirst { case j: Join => j }.get
      assert(!topBhj.left.isInstanceOf[PartialAggregate] &&
        !topBhj.right.isInstanceOf[PartialAggregate] &&
        innerSmj.left.isInstanceOf[PartialAggregate] &&
        innerSmj.right.isInstanceOf[PartialAggregate],
        s"expected both SMJ children pushed through top BHJ at ratio 1.0:\n$optTopBhj")
      assertValidOptimized(qTopBhjNoStat, optTopBhj)

      val optTopSmj = Optimize.execute(qTopSmjOverBhjNoStat)
      val topSmj = optTopSmj.collectFirst { case j: Join => j }.get
      assert(topSmj.left.isInstanceOf[PartialAggregate] &&
        topSmj.right.isInstanceOf[PartialAggregate] &&
        partialAggs(topSmj.left.asInstanceOf[PartialAggregate].child).isEmpty,
        s"expected both sides pushed directly below top SMJ at ratio 1.0:\n$optTopSmj")
      assertValidOptimized(qTopSmjOverBhjNoStat, optTopSmj)
    }
  }

  test("Partial stats and unique-key transforms: 1-level cap at ratio 1.0, uniqueBand at < 1.0") {
    // Transformed grouping expression over a unique column (`IF(uId > 0, 1, 0)`): upper-bound NDV
    // saturates `uniqueBand` with `lowerOpt = None`, while bare `(uId, IF(...))` proves uniqueness.
    val (uId, uX, uV, dId) = (attr("uId"), attr("uX"), attr("uV"), attr("dId"))
    val uniqFact = statsPlan(rowCount, 16,
      uId -> Some(colStat(rowCount)), uX -> Some(colStat(10)), uV -> Some(colStat(100)))
    val dimTab = statsPlan(rowCount, 16, dId -> Some(colStat(rowCount)))
    val qExprPush = uniqFact.join(dimTab, Inner, Some(If(uId > 0, Literal(1), Literal(0)) === dId))
      .groupBy(dId)(sum(uV).as("s")).analyze
    val qBareUnique = uniqFact.join(dimTab, Inner, Some(uId === dId))
      .select(uId, If(uX > 0, Literal(1), Literal(0)).as("xm"), uV)
      .groupBy(uId, $"xm")(sum(uV).as("s")).analyze

    withPushConf(ratio = 0.5) {
      // Under `cboOn` + `ratio < 1.0`, neither unproven unique-key transforms (`upperOpt = 1.0`)
      // nor bare unique keys push speculatively; CBO must prove `upperOpt <= threshold`.
      assert(partialAggs(Optimize.execute(qExprPush)).isEmpty)
      assert(partialAggs(Optimize.execute(qBareUnique)).isEmpty)
    }

    withPushConf(ratio = 1.0) {
      val exprJ10 = Optimize.execute(qExprPush).collectFirst { case j: Join => j }.get
      assert(exprJ10.left.isInstanceOf[PartialAggregate] &&
        exprJ10.right.isInstanceOf[PartialAggregate])
      assert(partialAggs(Optimize.execute(qBareUnique)).size === 2)

      // Mixed-stats nested join with distinct join keys (`k1` vs `k2`, so two real Exchanges):
      // leaves with stats below `uniqueBand` (`midSameKey` at depth 2) and depth-1 (`outerDim`)
      // push at ratio == 1.0, while depth-2 leaves with missing (`noStatLeaf`) or partial
      // (`partialStatLeaf`) stats do NOT.
      val (k1, k2, g1, v1) = (attr("k1"), attr("k2"), attr("g1"), attr("v1"))
      val (r1k, r2k) = (attr("r1k"), attr("r2k"))
      val noStatLeaf = LocalRelation(k1, k2, g1, v1)
      val partialStatLeaf = statsPlan(rowCount, 16,
        k1 -> Some(colStat(10)), k2 -> Some(colStat(10)), g1 -> None, v1 -> Some(colStat(100)))
      val midSameKey = statsPlan(rowCount, 16, r1k -> Some(colStat(10)))
      val outerDim = statsPlan(rowCount, 16, r2k -> Some(colStat(rowCount)))
      Seq(noStatLeaf, partialStatLeaf).foreach { leaf =>
        val qMidMixed = leaf.join(midSameKey, Inner, Some(k1 === r1k))
          .join(outerDim, Inner, Some(k2 === r2k))
          .groupBy(g1)(sum(v1).as("s")).analyze
        val optMidMixed = Optimize.execute(qMidMixed)
        val pushedLeaves = partialAggs(optMidMixed).flatMap(_.child.collectLeaves())
        assert(pushedLeaves.toSet === Set(midSameKey, outerDim),
          s"expected complete-stats leaves only at depth 2:\n$optMidMixed")
      }

      // Partial-stats depth-2 leaf with no complete-stats sibling falls back to 1-level push at
      // the top join's Exchange (never recursing into depth 2 when column stats are incomplete).
      val noStatMid = LocalRelation(attr("m1"), attr("m2"))
      val noStatOuter = LocalRelation(attr("o1"))
      val qPartialNested = partialStatLeaf
        .join(noStatMid, Inner, Some(k1 === noStatMid.output(0)))
        .join(noStatOuter, Inner, Some(k2 === noStatOuter.output(0)))
        .groupBy(g1)(sum(v1).as("s")).analyze
      val optPartialNested = Optimize.execute(qPartialNested)
      val topPartial = optPartialNested.collectFirst { case j: Join => j }.get
      assert(topPartial.left.isInstanceOf[PartialAggregate] &&
        topPartial.right.isInstanceOf[PartialAggregate] &&
        partialAggs(topPartial.left.asInstanceOf[PartialAggregate].child).isEmpty,
        s"must not recurse into depth-2 partial-stats leaf at ratio 1.0:\n$optPartialNested")
      assertValidOptimized(qPartialNested, optPartialNested)
    }
  }

  test("Q24 v2.7: CHAR readSidePadding and transform alongside PK do not hide uniqueness") {
    def charAttr(name: String): AttributeReference = AttributeReference(name, StringType)()
    def pad(a: AttributeReference, len: Int): Alias = Alias(
      CharVarcharUtils.addPaddingForScan(
        a, CharType(len), CharVarcharReadMode.Padding, firstClassTypes = false),
      a.name)()

    // Reproduces TPC-DS Q24 v2.7 where:
    //  - Left side joins fact + store/item/customer whose CHAR columns are wrapped in
    //    `readSidePadding`, with cross-leaf exact NDV >> rowCount (ratio == 1.0).
    //  - Right side (`customer_address`) has PK `ca_address_sk` plus `upper(ca_country)` and
    //    `readSidePadding` on `ca_zip`/`ca_state`.
    // Previously `readSidePadding` and `upper(ca_country)` globally set `isUpperBound = true` in
    // `estimateGroupReductionRatio`, turning proven `Some(1.0)` into `None` and causing BOTH sides
    // to be pushed with zero reduction.
    val (ssCust, ssItem, ssNet) = (attr("ss_cust"), attr("ss_item"), attr("ss_net"))
    val (iSk, iPrice, iColor) = (attr("i_sk"), attr("i_price"), charAttr("i_color"))
    val (cSk, cAddr, cCountry, cLast) =
      (attr("c_sk"), attr("c_addr"), charAttr("c_country"), charAttr("c_last"))
    val (caSk, caCountry, caZip, caState) =
      (attr("ca_sk"), charAttr("ca_country"), charAttr("ca_zip"), charAttr("ca_state"))

    val ss = statsPlan(10000000, 32,
      ssCust -> Some(colStat(1000000)),
      ssItem -> Some(colStat(30000)),
      ssNet -> Some(colStat(1000)))
    val iColorPad = pad(iColor, 20)
    val item = Project(Seq(iSk, iPrice, iColorPad), statsPlan(30000, 32,
      iSk -> Some(colStat(30000)), iPrice -> Some(colStat(10000)), iColor -> Some(colStat(92))))
    val cLastPad = pad(cLast, 30)
    val cust = Project(Seq(cSk, cAddr, cCountry, cLastPad), statsPlan(1000000, 32,
      cSk -> Some(colStat(1000000)), cAddr -> Some(colStat(500000)),
      cCountry -> Some(colStat(200)), cLast -> Some(colStat(5000))))
    val caZipPad = pad(caZip, 10)
    val caStatePad = pad(caState, 2)
    val ca = Project(Seq(caSk, caCountry, caZipPad, caStatePad), statsPlan(500000, 32,
      caSk -> Some(colStat(500000)), caCountry -> Some(colStat(200)),
      caZip -> Some(colStat(5000)), caState -> Some(colStat(51))))

    val leftSide = ss.join(item, Inner, Some(ssItem === iSk))
      .join(cust, Inner, Some(ssCust === cSk))
    val q24v27 = leftSide
      .join(ca, Inner, Some(cAddr === caSk && cCountry === Upper(caCountry)))
      .groupBy(cLastPad.toAttribute, caStatePad.toAttribute, iPrice, iColorPad.toAttribute)(
        sum(ssNet).as("netpaid")).analyze

    // For thresholds < 1.0 (even 0.99), proven non-reducible exact columns on BOTH sides must keep
    // `lowerOpt = Some(1.0)` and block push.
    withPushConf(ratio = 0.99) {
      assert(partialAggs(Optimize.execute(q24v27)).isEmpty,
        s"Q24 v2.7 with PK + CHAR readSidePadding must not push:\n${Optimize.execute(q24v27)}")

      // Q24 v1.4 (without PK `ca_sk` in join keys): `customer_address` truly reduces (NDV << 500k)
      // and STILL pushes even with `upper(ca_country)` + `readSidePadding`.
      val q24v14 = leftSide
        .join(ca, Inner, Some(cCountry === Upper(caCountry)))
        .groupBy(cLastPad.toAttribute, caStatePad.toAttribute, iPrice, iColorPad.toAttribute)(
          sum(ssNet).as("netpaid")).analyze
      val optV14 = Optimize.execute(q24v14)
      val topV14 = optV14.collectFirst { case j: Join => j }.get
      assert(!topV14.left.isInstanceOf[PartialAggregate] &&
        topV14.right.isInstanceOf[PartialAggregate],
        s"Q24 v1.4 must still push reducible customer_address:\n$optV14")

      // Partial column stats: a bare PK column (`pk`) proves non-reducibility even when another
      // grouping column (`missingCol`) lacks column NDV stats.
      val (pk, missingCol, v) = (attr("pk"), attr("missingCol"), attr("v"))
      val (rk, rv) = (attr("rk"), attr("rv"))
      val partialFact = statsPlan(rowCount, 16,
        pk -> Some(colStat(rowCount)), missingCol -> None, v -> Some(colStat(100)))
      val partialDim = statsPlan(rowCount, 16, rk -> Some(colStat(rowCount)), rv -> None)
      val qPartial = partialFact.join(partialDim, Inner, Some(pk === rk))
        .groupBy(pk, missingCol)(sum(v).as("s")).analyze
      assert(partialAggs(Optimize.execute(qPartial)).isEmpty)

      // Positive escape-hatch check: `ratio == 1.0` overrides CBO and `uniqueBand`.
      withPushConf(ratio = 1.0) {
        assert(partialAggs(Optimize.execute(q24v27)).nonEmpty)
        assert(partialAggs(Optimize.execute(qPartial)).size === 2)
      }
    }
  }

  test("Cartesian-fallback BHJ does not trigger expanding-join push into build side") {
    // Reproduces TPC-DS q16/q18a/q94/q95 where an equi-join BHJ lacks column stats on a join key,
    // causing `JoinEstimation` to fall back to `leftRows * rightRows`. `isShuffleBoundary` must
    // not mistake that fallback for a genuine >2x expanding join and push into the build side.
    val (fkNoStat, fv, dk, dg) = (attr("fkNoStat"), attr("fv"), attr("dk"), attr("dg"))
    val bigFact = statsPlan(1000000, 32,
      fkNoStat -> None, fv -> Some(colStat(1000)))
    val smallDim = statsPlan(10000, 16,
      dk -> Some(colStat(100)), dg -> Some(colStat(10)))
    val bhjFallback = bigFact.join(smallDim, Inner, Some(fkNoStat === dk)).analyze
    val qFallback = bhjFallback.groupBy(dg)(sum(fv).as("s")).analyze

    val (fkExp, dkExp) = (attr("fkExp"), attr("dkExp"))
    val bigFactExp = statsPlan(1000000, 32,
      fkExp -> Some(colStat(10)), fv -> Some(colStat(1000)))
    val smallDimExp = statsPlan(10000, 16,
      dkExp -> Some(colStat(10)), dg -> Some(colStat(10)))
    val bhjRealExpanding = bigFactExp.join(smallDimExp, Inner, Some(fkExp === dkExp)).analyze
    val qRealExpanding = bhjRealExpanding.groupBy(dg)(sum(fv).as("s")).analyze

    val crossJoin = bigFact.join(smallDim, Cross, None).analyze

    withPushConf(ratio = 0.5, broadcastThreshold = 10L * 1024 * 1024) {
      assert(partialAggs(Optimize.execute(qFallback)).isEmpty,
        s"cartesian-fallback BHJ must not push into build or probe side:\n" +
          Optimize.execute(qFallback))
      assert(partialAggs(Optimize.execute(qRealExpanding)).size === 2,
        s"genuine >2x expanding BHJ with key stats must still push:\n" +
          Optimize.execute(qRealExpanding))
    }

    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024) {
      assert(partialAggs(Optimize.execute(qFallback)).isEmpty)
    }
  }

  test("Cartesian-fallback inner join does not poison estimateReductionRatio denominator") {
    // Reproduces TPC-DS q72: an inner equi-join missing join-key stats produces a Cartesian
    // `rowCount = leftRows * rightRows`, which would otherwise dwarf the real leaf NDVs and make
    // a 100%-unique composite key `(pk1, pk2)` look like `ratio << 0.5`.
    val (pk1, pk2, fkNoStat, sk, fv) =
      (attr("pk1"), attr("pk2"), attr("fkNoStat"), attr("sk"), attr("fv"))
    val (dkNoStat, ok) = (attr("dkNoStat"), attr("ok"))
    val fact = statsPlan(10000, 32,
      pk1 -> Some(colStat(10000)),
      pk2 -> Some(colStat(10000)),
      fkNoStat -> None,
      sk -> Some(colStat(100)),
      fv -> Some(colStat(100)))
    val dimNoStat = statsPlan(1000, 16, dkNoStat -> None)
    val outerDim = statsPlan(10000, 16, ok -> Some(colStat(10000)))

    val poisonedInner = fact.join(dimNoStat, Inner, Some(fkNoStat === dkNoStat)).analyze
    val qCountStar = poisonedInner.join(outerDim, Inner, Some(sk === ok))
      .groupBy(pk1, pk2)(count(Literal(1)).as("cnt")).analyze

    // LeftSemi propagates only the left side's rowCount, so a cartesian fallback inside the right
    // side must not poison `estimateReductionRatio` on the clean left side.
    val cleanLeft = statsPlan(10000, 16,
      attr("lk") -> Some(colStat(100)), attr("lg") -> Some(colStat(10)))
    val semiOverPoisonedRight =
      cleanLeft.join(poisonedInner, LeftSemi, Some(cleanLeft.output(0) === sk)).analyze

    withPushConf(ratio = 0.5) {
      assert(AggregateEstimation.estimateGroupReductionRatio(
        poisonedInner, Seq(pk1, pk2, sk)).isEmpty)
      assert(partialAggs(Optimize.execute(qCountStar)).isEmpty,
        s"COUNT(*) over poisoned cartesian-fallback join must not push at ratio 0.5:\n" +
          Optimize.execute(qCountStar))

      val semiRatio = AggregateEstimation.estimateGroupReductionRatio(
        semiOverPoisonedRight, Seq(cleanLeft.output(1)))
      assert(semiRatio.exists(_ < 0.01))
    }
  }

  test("Benefit ratio monotonicity, partial stats rejection, and constant grouping") {
    // 1. Partial stats under `cboOn` + `ratio < 1.0` must be rejected regardless of known-column
    //    NDV (both high 0.80 and low 0.16).
    val (k, missingCol, v, dk) = (attr("k"), attr("missingCol"), attr("v"), attr("dk"))
    val partialFact = statsPlan(rowCount, 16,
      k -> Some(colStat(800)), missingCol -> None, v -> Some(colStat(100)))
    val dim = statsPlan(rowCount, 16, dk -> Some(colStat(800)))
    val qPartialLower = partialFact.join(dim, Inner, Some(k === dk))
      .groupBy(k, missingCol)(sum(v).as("s")).analyze

    // 2. Monotonicity across `threshold` (0.5 -> 0.8 -> 1.0):
    //    - `ndv = 100` (ratio 0.10): pushes & recurses at 0.5, 0.8, and 1.0.
    //    - `ndv = 700` (ratio 0.70): rejected at 0.5, pushes & recurses at BOTH 0.8 and 1.0
    //      (monotonic because depth-2 at 1.0 uses `uniqueBand = 0.95`, not a hardcoded 0.5).
    //    - `ndv = 980` (ratio 0.98 >= uniqueBand): rejected at 0.5 and 0.8, pushes depth-1 only at
    //      1.0 without recursing into depth 2.
    def makeTransformQueries(ndv: BigInt): (LogicalPlan, LogicalPlan) = {
      val s = AttributeReference(s"s_$ndv", StringType)()
      val tv = attr(s"tv_$ndv")
      val d1 = AttributeReference(s"d1_$ndv", StringType)()
      val d1b = attr(s"d1b_$ndv")
      val d2 = attr(s"d2_$ndv")
      val f = statsPlan(rowCount, 16, s -> Some(colStat(ndv)), tv -> Some(colStat(100)))
      val r1 = statsPlan(rowCount, 16, d1 -> Some(colStat(ndv)), d1b -> Some(colStat(ndv)))
      val r2 = statsPlan(rowCount, 16, d2 -> Some(colStat(ndv)))
      val q1 = f.join(r1, Inner, Some(Upper(s) === d1)).groupBy(d1)(sum(tv).as("s")).analyze
      val q2 = f.join(r1, Inner, Some(Upper(s) === d1))
        .join(r2, Inner, Some(d1b === d2)).groupBy(d2)(sum(tv).as("s")).analyze
      (q1, q2)
    }
    val (qTr100Lvl1, qTr100Lvl2) = makeTransformQueries(100)
    val (qTr700Lvl1, qTr700Lvl2) = makeTransformQueries(700)
    val (qTr980Lvl1, qTr980Lvl2) = makeTransformQueries(980)

    withPushConf(ratio = 0.5) {
      assert(partialAggs(Optimize.execute(qPartialLower)).isEmpty)
      val (kLow, missingLow, vLow, dkLow) =
        (attr("kLow"), attr("missingLow"), attr("vLow"), attr("dkLow"))
      val partialLowFact = statsPlan(rowCount, 16,
        kLow -> Some(colStat(160)), missingLow -> None, vLow -> Some(colStat(100)))
      val dimLow = statsPlan(rowCount, 16, dkLow -> Some(colStat(rowCount)))
      val qPartialLow = partialLowFact.join(dimLow, Inner, Some(kLow === dkLow))
        .groupBy(kLow, missingLow)(sum(vLow).as("s")).analyze
      assert(partialAggs(Optimize.execute(qPartialLow)).isEmpty,
        s"cboOn ratio 0.5 must not speculatively push partial column stats (Q30/Q81):\n" +
          Optimize.execute(qPartialLow))

      assert(partialAggs(Optimize.execute(qTr100Lvl1)).size === 2)
      Seq(qTr700Lvl1, qTr980Lvl1, qTr700Lvl2, qTr980Lvl2).foreach { q =>
        assert(partialAggs(Optimize.execute(q)).isEmpty)
      }
      assert(partialAggs(Optimize.execute(qTr100Lvl2))
        .exists(pa => !pa.child.exists(_.isInstanceOf[Join])))

      // 3. Empty and constant-only grouping keys report exact `Some(1.0 / rowCount)`.
      val expectedConst = Some(1.0 / rowCount.toDouble)
      assert(AggregateEstimation.estimateGroupReductionRatio(partialFact, Nil) === expectedConst)
      assert(AggregateEstimation.estimateGroupReductionRatio(partialFact, Seq(Literal(1))) ===
        expectedConst)
    }

    withPushConf(ratio = 0.8) {
      // `ratio = 0.70 <= 0.8`: recurses to depth 2; `0.98 >= uniqueBand`: still rejected.
      assert(partialAggs(Optimize.execute(qTr700Lvl2))
        .exists(pa => !pa.child.exists(_.isInstanceOf[Join])))
      assert(partialAggs(Optimize.execute(qTr980Lvl1)).isEmpty)
    }

    withPushConf(ratio = 1.0) {
      Seq(qTr100Lvl1, qTr700Lvl1, qTr980Lvl1).foreach { q =>
        val j = Optimize.execute(q).collectFirst { case join: Join => join }.get
        assert(j.left.isInstanceOf[PartialAggregate] && j.right.isInstanceOf[PartialAggregate])
      }
      // Strict monotonicity: both 0.10 and 0.70 (< uniqueBand 0.95) recurse to depth 2 at 1.0,
      // while 0.98 (>= uniqueBand) caps at depth 1.
      Seq(qTr100Lvl2, qTr700Lvl2).foreach { q =>
        assert(partialAggs(Optimize.execute(q))
          .exists(pa => !pa.child.exists(_.isInstanceOf[Join])))
      }
      val opt980Lvl2 = Optimize.execute(qTr980Lvl2)
      val top980 = opt980Lvl2.collectFirst { case join: Join => join }.get
      assert(top980.left.isInstanceOf[PartialAggregate] &&
        top980.left.asInstanceOf[PartialAggregate].child.exists(_.isInstanceOf[Join]) &&
        partialAggs(top980.left.asInstanceOf[PartialAggregate].child).isEmpty,
        s"cboOn ratio 1.0 must stop depth-2 recursion at uniqueBand:\n$opt980Lvl2")
    }
  }

  test("cboOn ratio = 1.0: depth-2 uniqueBand cap") {
    // 1. Q24a/b pattern at `cboOn` + `ratio = 1.0`: top SMJ pushes BOTH sides at depth 1 (reducing
    //    `ca` and pushing 1 PA above the left subtree), but does NOT recurse into unique-band
    //    depth-2 leaves (`store_sales` / `store_returns` with `ratio = 1.0 >= uniqueBand`).
    val (ssTk, ssCust, ssNet) = (attr("ssTk"), attr("ssCust"), attr("ssNet"))
    val (srTk, caCust, caState) = (attr("srTk"), attr("caCust"), attr("caState"))
    val ss = statsPlan(10000, 24,
      ssTk -> Some(colStat(10000)), ssCust -> Some(colStat(5000)), ssNet -> Some(colStat(100)))
    val sr = statsPlan(10000, 16, srTk -> Some(colStat(10000)))
    val ca = statsPlan(10000, 16, caCust -> Some(colStat(50)), caState -> Some(colStat(10)))
    val qQ24 = ss.join(sr, Inner, Some(ssTk === srTk))
      .join(ca, Inner, Some(ssCust === caCust))
      .groupBy(caState)(sum(ssNet).as("s")).analyze

    withPushConf(ratio = 1.0) {
      val optQ24 = Optimize.execute(qQ24)
      val topQ24 = optQ24.collectFirst { case j: Join => j }.get
      assert(topQ24.left.isInstanceOf[PartialAggregate] &&
        topQ24.right.isInstanceOf[PartialAggregate] &&
        partialAggs(topQ24.left.asInstanceOf[PartialAggregate].child).isEmpty,
        s"ratio = 1.0 must stop at depth 1 when depth-2 leaves are in uniqueBand:\n$optQ24")
      assertValidOptimized(qQ24, optQ24)
    }

    // 2. Q95 SetDeduplication recursion at `cboOn` + `ratio = 1.0`: depth-2 self-join leaves with
    //    `ratio = 0.3 < uniqueBand` STILL recurse and deduplicate before the M:N self-join.
    val (wsOrd1, wsWh1) = (attr("wsOrd1"), attr("wsWh1"))
    val (wsOrd2, wsWh2) = (attr("wsOrd2"), attr("wsWh2"))
    val outerOrd = attr("outerOrd")
    val outerFact = statsPlan(10000, 16, outerOrd -> Some(colStat(10000)))
    val ws1 = statsPlan(10000, 16, wsOrd1 -> Some(colStat(300)), wsWh1 -> Some(colStat(10)))
    val ws2 = statsPlan(10000, 16, wsOrd2 -> Some(colStat(300)), wsWh2 -> Some(colStat(10)))
    val qQ95 = outerFact.join(
      ws1.join(ws2, Inner, Some(wsOrd1 === wsOrd2 && wsWh1 =!= wsWh2)).select(wsOrd1),
      LeftSemi, Some(outerOrd === wsOrd1)).analyze

    withPushConf(ratio = 1.0) {
      val optQ95 = Optimize.execute(qQ95)
      val pushedLeaves = partialAggs(optQ95).flatMap(_.child.collectLeaves())
      assert(pushedLeaves.toSet === Set(ws1, ws2),
        s"Q95 depth-2 SetDeduplication below uniqueBand must still recurse at 1.0:\n$optQ95")
    }
  }

  test("cboOff: 1-level single-sided no-mult push at 0.5 and dual-sided 1-level push at 1.0") {
    // Even when tables carry catalog `rowCount` stats, `cbo.enabled = false` strictly uses the
    // no-CBO 1-level policy (no recursion).
    val (a1, a2, av) = (attr("a1"), attr("a2"), attr("av"))
    val (b1, bv) = (attr("b1"), attr("bv"))
    val (c1, cg) = (attr("c1"), attr("cg"))
    val tA = statsPlan(10000, 24,
      a1 -> Some(colStat(10)), a2 -> Some(colStat(10)), av -> Some(colStat(100)))
    val tB = statsPlan(10000, 16, b1 -> Some(colStat(10)), bv -> Some(colStat(100)))
    val tC = statsPlan(10000, 16, c1 -> Some(colStat(10)), cg -> Some(colStat(5)))

    // 1. Dual-sided aggregate join (Q64/Q49 pattern): BOTH sides own SUMs, so pushing either side
    //    would require cross-side `partial_count(1)` (`mult`).
    val qDualAgg = tA.join(tB, Inner, Some(a1 === b1))
      .groupBy(a1)(sum(av).as("sa"), sum(bv).as("sb")).analyze
    // 2. Single-sided aggregate + COUNT(*) (Q14a star-join pattern): left owns ALL column-ref
    //    aggregates, so left pushes at 0.5 without introducing cross-side `mult`.
    val qSingleWithCount = tA.join(tB, Inner, Some(a1 === b1))
      .groupBy(a1)(sum(av).as("sa"), count(Literal(1)).as("cnt")).analyze
    // 3. Nested 3-way SMJ: must NOT recurse to depth 2 under `cboOff`, even at ratio = 1.0 and
    //    even though leaf `StatsTestPlan`s carry low-NDV stats.
    val qNested = tA.join(tB, Inner, Some(a1 === b1))
      .join(tC, Inner, Some(a2 === c1))
      .groupBy(cg)(sum(av).as("sa")).analyze
    // 4. Pure DISTINCT Inner join (Q38/Q87 pattern): zero buffer/mult overhead -> pushes BOTH
    //    sides 1 level at 0.5 and 1.0.
    val qDistinct = tA.join(tB, Inner, Some(a1 === b1)).groupBy(a2, bv)(a2, bv).analyze

    withPushConf(ratio = 0.5, extra = Seq(SQLConf.CBO_ENABLED.key -> "false")) {
      assert(partialAggs(Optimize.execute(qDualAgg)).isEmpty,
        s"cboOff 0.5 must skip dual-sided agg SMJ (Q64/Q49):\n${Optimize.execute(qDualAgg)}")

      val jSingle = Optimize.execute(qSingleWithCount).collectFirst { case j: Join => j }.get
      assert(jSingle.left.isInstanceOf[PartialAggregate] &&
        !jSingle.right.isInstanceOf[PartialAggregate])

      val topNested05 = Optimize.execute(qNested).collectFirst { case j: Join => j }.get
      assert(topNested05.left.isInstanceOf[PartialAggregate] &&
        !topNested05.right.isInstanceOf[PartialAggregate] &&
        partialAggs(topNested05.left.asInstanceOf[PartialAggregate].child).isEmpty,
        s"cboOff 0.5 must cap at 1 shuffle level without recursing:\n${Optimize.execute(qNested)}")

      val jDist05 = Optimize.execute(qDistinct).collectFirst { case j: Join => j }.get
      assert(jDist05.left.isInstanceOf[PartialAggregate] &&
        jDist05.right.isInstanceOf[PartialAggregate])
    }

    withPushConf(ratio = 1.0, extra = Seq(SQLConf.CBO_ENABLED.key -> "false")) {
      val jDual10 = Optimize.execute(qDualAgg).collectFirst { case j: Join => j }.get
      assert(jDual10.left.isInstanceOf[PartialAggregate] &&
        jDual10.right.isInstanceOf[PartialAggregate])

      val topNested10 = Optimize.execute(qNested).collectFirst { case j: Join => j }.get
      assert(topNested10.left.isInstanceOf[PartialAggregate] &&
        topNested10.right.isInstanceOf[PartialAggregate] &&
        partialAggs(topNested10.left.asInstanceOf[PartialAggregate].child).isEmpty,
        s"cboOff 1.0 must push both sides at depth 1 without recursing:\n" +
          Optimize.execute(qNested))
    }
  }

  test("isAlreadyReduced recognizes EqualNullSafe (Coalesce, IsNull) bijection on distinctKeys") {
    // Reproduces TPC-DS Q38/Q87 (`SELECT COUNT(*) FROM (d1 INTERSECT/EXCEPT d2) INTERSECT/EXCEPT
    // d3`): `ExtractEquiJoinKeys` rewrites `<=>` into `(Coalesce(col, default), IsNull(col))`
    // pairs, which are a bijection with `col` and must match `plan.distinctKeys`.
    val (l1, l2, d1) = (
      AttributeReference("l1", StringType, nullable = true)(),
      AttributeReference("l2", StringType, nullable = true)(),
      AttributeReference("d1", IntegerType, nullable = true)())
    val (r1, r2, d2) = (
      AttributeReference("r1", StringType, nullable = true)(),
      AttributeReference("r2", StringType, nullable = true)(),
      AttributeReference("d2", IntegerType, nullable = true)())
    val (t1, t2, d3) = (
      AttributeReference("t1", StringType, nullable = true)(),
      AttributeReference("t2", StringType, nullable = true)(),
      AttributeReference("d3", IntegerType, nullable = true)())

    val leftAgg = statsPlan(10000, 24,
      l1 -> Some(colStat(50)), l2 -> Some(colStat(50)), d1 -> Some(colStat(10)))
      .groupBy(l1, l2, d1)(l1, l2, d1)
    val midAgg = statsPlan(10000, 24,
      r1 -> Some(colStat(50)), r2 -> Some(colStat(50)), d2 -> Some(colStat(10)))
      .groupBy(r1, r2, d2)(r1, r2, d2)
    val rightAgg = statsPlan(10000, 24,
      t1 -> Some(colStat(50)), t2 -> Some(colStat(50)), d3 -> Some(colStat(10)))
      .groupBy(t1, t2, d3)(t1, t2, d3)

    Seq(LeftSemi, LeftAnti).foreach { jt =>
      val qNullSafe = leftAgg
        .join(midAgg, jt, Some((l1 <=> r1) && (l2 <=> r2) && (d1 <=> d2)))
        .join(rightAgg, jt, Some((l1 <=> t1) && (l2 <=> t2) && (d1 <=> d3)))
        .groupBy()(count(Literal(1)).as("cnt")).analyze

      Seq(0.5, 1.0).foreach { r =>
        withPushConf(ratio = r) {
          assert(partialAggs(Optimize.execute(qNullSafe)).isEmpty,
            s"already-distinct $jt with EqualNullSafe must not push PA at ratio=$r:\n" +
              Optimize.execute(qNullSafe))
        }
      }
    }
  }

  test("SetDeduplication traverses non-expanding BHJ to deduplicate deeper SMJ children") {
    val (f1k, f1d, f1v) = (attr("f1k"), attr("f1d"), attr("f1v"))
    val (f2k, f2v) = (attr("f2k"), attr("f2v"))
    val (dk, dg) = (attr("dk"), attr("dg"))
    val fact1 = statsPlan(rowCount, 16,
      f1k -> Some(colStat(50)), f1d -> Some(colStat(20)), f1v -> Some(colStat(20)))
    val fact2 = statsPlan(rowCount, 16, f2k -> Some(colStat(50)), f2v -> Some(colStat(20)))
    val dim = statsPlan(100, 16, dk -> Some(colStat(100)), dg -> Some(colStat(10)))

    // 1. COUNT(DISTINCT) over (fact1 SMJ fact2) BHJ dim: top join is non-expanding BHJ.
    val qCountDistinct = fact1.join(fact2, Inner, Some(f1k === f2k))
      .join(dim, Inner, Some(f1d === dk))
      .groupBy(dg)(countDistinct(f1v).as("cd")).analyze
    // 2. DISTINCT over (fact1 LeftOuter fact2) BHJ dim: LeftOuter defers to SetDeduplication.
    val qLeftOuterDistinct = fact1.join(fact2, LeftOuter, Some(f1k === f2k))
      .join(dim, Inner, Some(f1d === dk))
      .groupBy(dg, f1v, f2v)(dg, f1v, f2v).analyze

    Seq(true, false).foreach { cbo =>
      val extra = Seq(
        SQLConf.CBO_ENABLED.key -> cbo.toString,
        SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "10000")
      withPushConf(ratio = 0.5, extra = extra) {
        Seq(qCountDistinct, qLeftOuterDistinct).foreach { q =>
          val opt = Optimize.execute(q)
          val topBhj = opt.collectFirst { case j: Join => j }.get
          val innerSmj = topBhj.left.collectFirst { case j: Join => j }.get
          assert(!topBhj.left.isInstanceOf[PartialAggregate] &&
            !topBhj.right.isInstanceOf[PartialAggregate],
            s"must not push directly onto top BHJ (cbo=$cbo):\n$opt")
          assert(innerSmj.left.isInstanceOf[PartialAggregate] &&
            innerSmj.right.isInstanceOf[PartialAggregate],
            s"must traverse BHJ to deduplicate deeper SMJ children (cbo=$cbo):\n$opt")
          assertValidOptimized(q, opt)
        }
      }
    }
  }

  test("cboOff 0.5 skips blind COUNT(*)-only multiplicity widening, while 1.0 pushes both sides") {
    val (sk, sg) = (attr("sk"), attr("sg"))
    val (bk, bg) = (attr("bk"), attr("bg"))
    val small = statsPlan(10000, 16, sk -> Some(colStat(100)), sg -> Some(colStat(10)))
    val big = statsPlan(100000, 16, bk -> Some(colStat(100)), bg -> Some(colStat(10)))

    val qInnerCountStar = small.join(big, Inner, Some(sk === bk))
      .groupBy(sg)(count(Literal(1)).as("cnt")).analyze
    val qSemiCountStar = small.join(big, LeftSemi, Some(sk === bk))
      .groupBy(sg)(count(Literal(1)).as("cnt")).analyze

    val cboOff = Seq(SQLConf.CBO_ENABLED.key -> "false")
    withPushConf(ratio = 0.5, extra = cboOff) {
      assert(partialAggs(Optimize.execute(qInnerCountStar)).isEmpty)
      val jSemi = Optimize.execute(qSemiCountStar).collectFirst { case j: Join => j }.get
      assert(!jSemi.left.isInstanceOf[PartialAggregate] &&
        jSemi.right.isInstanceOf[PartialAggregate])
    }
    withPushConf(ratio = 1.0, extra = cboOff) {
      val jInner10 = Optimize.execute(qInnerCountStar).collectFirst { case j: Join => j }.get
      assert(jInner10.left.isInstanceOf[PartialAggregate] &&
        jInner10.right.isInstanceOf[PartialAggregate])
      val jSemi10 = Optimize.execute(qSemiCountStar).collectFirst { case j: Join => j }.get
      assert(jSemi10.left.isInstanceOf[PartialAggregate] &&
        jSemi10.right.isInstanceOf[PartialAggregate])
    }
  }

  test("AggregateEstimation.estimateGroupReductionRatio rejects Cartesian fallback and huge " +
      "rowCounts") {
    val (lk, lv) = (attr("lk"), attr("lv"))
    val (rk, rv) = (attr("rk"), attr("rv"))
    val (ok, ov) = (attr("ok"), attr("ov"))
    // Missing join-key stats on `lk = rk` triggers Cartesian fallback (10000 * 10000 = 1e8).
    val leftNoKeyStat = statsPlan(10000, 16, lk -> None, lv -> Some(colStat(10000)))
    val rightNoKeyStat = statsPlan(10000, 16, rk -> None, rv -> Some(colStat(10000)))
    val poisonedJoin = Join(leftNoKeyStat, rightNoKeyStat, Inner, Some(lk === rk), JoinHint.NONE)
    val other = statsPlan(500000000L, 16, ok -> Some(colStat(500000000L)), ov -> None)

    val viaDeduplicate = Deduplicate(Seq(lk, lv), Project(Seq(lk, lv), poisonedJoin))
    val viaIntersect = Intersect(Project(Seq(lk, lv), poisonedJoin), other, isAll = false)
    val viaSample = Sample(0.0, 0.1, withReplacement = false, 42L, Project(Seq(lk, lv),
      poisonedJoin))
    val viaLocalLimit = LocalLimit(Literal(100), Project(Seq(lk, lv), poisonedJoin))
    val viaZeroLocalLimit = LocalLimit(Literal(0), Project(Seq(lk, lv), poisonedJoin))
    val viaExcept = Except(Project(Seq(lk, lv), poisonedJoin), other, isAll = false)
    val cteDef = CTERelationDef(Project(Seq(lk, lv), poisonedJoin))
    val viaCte = WithCTE(Project(Seq(lk, lv), poisonedJoin), Seq(cteDef))
    val hugeRows = BigInt(10).pow(310)
    val hugePlan = StatsTestPlan(
      Seq(lk), rowCount = hugeRows,
      AttributeMap(Seq(lk -> colStat(100L))), size = Some(hugeRows))
    withSQLConf(SQLConf.CBO_ENABLED.key -> "true") {
      assert(AggregateEstimation.estimateGroupReductionRatio(viaDeduplicate, Seq(lk, lv)).isEmpty)
      assert(AggregateEstimation.estimateGroupReductionRatio(viaIntersect, Seq(lk, lv)).isEmpty)
      assert(AggregateEstimation.estimateGroupReductionRatio(viaSample, Seq(lk, lv)).isEmpty)
      assert(AggregateEstimation.estimateGroupReductionRatio(viaLocalLimit, Seq(lk, lv)).isEmpty)
      assert(AggregateEstimation.estimateGroupReductionRatio(viaZeroLocalLimit, Seq(lk, lv)) ===
        Some(1.0))
      assert(AggregateEstimation.estimateGroupReductionRatio(viaExcept, Seq(lk, lv)).isEmpty)
      assert(AggregateEstimation.estimateGroupReductionRatio(viaCte, Seq(lk, lv)).isEmpty)
      assert(AggregateEstimation.estimateGroupReductionRatio(hugePlan, Seq(lk)).isEmpty)
    }
  }

  test("SafetyGuard protects subtrees and subqueries beneath a DPP-only Filter in buildQuery") {
    val (fk, dk, ck, t1k, t1v, t2k) = (
      attr("fk"), attr("dk"), attr("ck"), attr("t1k"), attr("t1v"), attr("t2k"))
    val fact = statsPlan(10000000, 16, fk -> Some(colStat(1000)))
    val dim = statsPlan(1000, 16, dk -> Some(colStat(1000)))
    val dim2 = statsPlan(100, 16, ck -> Some(colStat(100)))
    val t1 = statsPlan(500000, 16, t1k -> Some(colStat(10)), t1v -> None)
    val t2 = statsPlan(500000, 16, t2k -> Some(colStat(10)))

    val innerSubAgg = t1.join(t2, Inner, Some(t1k === t2k))
      .groupBy()(sum(t1v).as("s")).analyze
    val dimWithSub = Filter(Cast(dk, LongType) > ScalarSubquery(innerSubAgg), dim)
    val dpp2 = DynamicPruningSubquery(dk, dim2, Seq(ck), Seq(0), onlyInBroadcast = true)()
    // DPP-only Filter wrapping `dimWithSub`: `withoutDppFilters(dpp1Build)` equals `dimWithSub`.
    val dpp1Build = Filter(dpp2, dimWithSub)
    val dpp1 = DynamicPruningSubquery(fk, dpp1Build, Seq(dk), Seq(0), onlyInBroadcast = true)()
    val q = Aggregate(
      Seq(fk),
      Seq(count(Literal(1)).as("cnt")),
      Join(Filter(dpp1, fact), dpp1Build, Inner, Some(fk === dk), JoinHint.NONE))

    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024) {
      val opt = applyPushRules(q)
      val outerJoin = opt.collectFirst { case j: Join => j }.get
      // The ScalarSubquery inside `dimWithSub` on the protected build side must stay untouched.
      assert(outerJoin.right.subqueries.forall(p => partialAggs(p).isEmpty),
        s"subquery beneath DPP-only Filter in buildQuery must stay protected:\n$opt")
    }
  }

  test("PushPartialDeduplicationThroughJoin traverses Cross BHJ and alias Project, skips " +
      "qualified non-equi broadcast joins, and respects MERGE hint / collated keys") {
    val (ak, av, bk, ck, cg) = (attr("ak"), attr("av"), attr("bk"), attr("ck"), attr("cg"))
    val bigA = statsPlan(1000000, 16, ak -> Some(colStat(100)), av -> Some(colStat(100)))
    val bigB = statsPlan(1000000, 16, bk -> Some(colStat(100)))
    val smallC = statsPlan(100, 16, ck -> Some(colStat(100)), cg -> Some(colStat(10)))

    withPushConf(ratio = 0.5, broadcastThreshold = 10L * 1024 * 1024) {
      // 1. Non-expanding Cross equi-join BHJ above a shuffle join lets deduplication descend.
      val crossBhjQ = bigA.join(bigB, Inner, Some(ak === bk))
        .join(smallC, Cross, Some(ak === ck))
        .groupBy(ak, cg)(ak, cg).analyze
      val optCross = applyPushRules(crossBhjQ)
      assert(partialAggs(optCross).size === 2,
        s"expected PushPartialDeduplicationThroughJoin to traverse Cross BHJ:\n$optCross")

      // 2. Deterministic alias Project beneath a non-expanding BHJ lets deduplication descend.
      val aliasProj = Project(Seq(ak, (av + 1).as("av1")),
        bigA.join(bigB, Inner, Some(ak === bk)))
      val aliasBhjQ = aliasProj.join(smallC, Inner, Some(ak === ck))
        .groupBy(ak, $"av1", cg)(ak, $"av1", cg).analyze
      val optAlias = applyPushRules(aliasBhjQ)
      assert(partialAggs(optAlias).size === 2,
        s"expected deduplication to traverse deterministic alias Project under BHJ:\n$optAlias")

      // 3. Qualified non-equi broadcast join (BroadcastRangeJoin/BNLJ over smallC <= 10 MB)
      //    has no shuffle boundary and must not push PartialAggregate onto unshuffled probe/build.
      val nonEquiDistinctQ = bigA.join(smallC, Inner, Some(ak < ck))
        .groupBy(ak, cg)(ak, cg).analyze
      assert(partialAggs(applyPushRules(nonEquiDistinctQ)).isEmpty,
        s"non-equi broadcast join must not push PartialAggregate:\n" +
          applyPushRules(nonEquiDistinctQ))

      val nonEquiSemiQ = bigA.join(smallC, LeftSemi, Some(ak > ck)).analyze
      assert(partialAggs(applyPushRules(nonEquiSemiQ)).isEmpty,
        s"non-equi LeftSemi over small broadcastable right side must not push:\n" +
          applyPushRules(nonEquiSemiQ))

      // 4. MERGE hint overrides size-based broadcast so small tables are treated as SMJ boundaries.
      val small1 = statsPlan(10000, 16, ak -> Some(colStat(10)), av -> None)
      val small2 = statsPlan(10000, 16, bk -> Some(colStat(10)))
      val mergeHintQ = Join(small1, small2, Inner, Some(ak === bk),
        JoinHint(Some(HintInfo(Some(SHUFFLE_MERGE))), None))
        .groupBy(ak)(sum(av).as("s")).analyze
      val optMerge = applyPushRules(mergeHintQ)
      assert(partialAggs(optMerge).size === 2,
        s"expected MERGE-hinted join to be treated as shuffle boundary:\n$optMerge")

      // 5. Non-binary collated keys (`UTF8_LCASE`) cannot use BHJ -> treated as shuffle boundary.
      val colL = AttributeReference("col_l", StringType("UTF8_LCASE"))()
      val colR = AttributeReference("col_r", StringType("UTF8_LCASE"))()
      val smallColL = statsPlan(10000, 16, colL -> Some(colStat(10)), av -> None)
      val smallColR = statsPlan(10000, 16, colR -> Some(colStat(10)))
      val colQ = smallColL.join(smallColR, Inner, Some(colL === colR))
        .groupBy(colL)(sum(av).as("s")).analyze
      val optCol = applyPushRules(colQ)
      assert(partialAggs(optCol).size === 2,
        s"expected UTF8_LCASE join to be treated as shuffle boundary:\n$optCol")
    }

    // 6. DeduplicateRelations.dedupRight / collectConflictPlans renews BOTH PartialAggregate's
    //    bufferAttributes and its child's conflicting attributes in a single pass. Using Project
    //    aliases on the left matching `ak`'s and `buf`'s ExprIds ensures `renewDuplicatedRelations`
    //    (keyed by plan class) does not resolve the conflict before `dedupRight` runs.
    val cnt = Count(Literal(1)).toAggregateExpression().copy(mode = Partial)
    val buf = cnt.aggregateFunction.aggBufferAttributes.head.newInstance()
    val leaf = LocalRelation(ak, av)
    val pa = PartialAggregate(Seq(ak), Seq(cnt), Seq(buf), leaf)
    val (lx, ly) = (attr("lx"), attr("ly"))
    val collidingLeft = Project(
      Seq(Alias(lx, "ak")(exprId = ak.exprId), Alias(ly, "buf")(exprId = buf.exprId)),
      LocalRelation(lx, ly))
    val collidingRight = Project(Seq(ak, buf), pa)
    val joined = Join(collidingLeft, collidingRight, Inner, Some(ak === ak), JoinHint.NONE)
    val deduped = DeduplicateRelations(joined).asInstanceOf[Join]
    assert(deduped.duplicateResolved,
      s"single-pass dedupRight must renew both child and PartialAggregate buffers:\n$deduped")
    assert(deduped.left.outputSet.intersect(deduped.right.outputSet).isEmpty)
    assert(deduped.right.resolved)
  }

  test("Broadcast build-side buffer inflation rollback, non-DPP flip guard, duplicate agg " +
      "resultIds, and hasDirectPartialAggregate unary traversal") {
    val (fk, fv, dk, dv, d2) = (attr("fk"), attr("fv"), attr("dk"), attr("dv"), attr("d2"))

    // 1. Expanding BHJ with a narrow build side just below the 10 MB broadcast threshold:
    //    adding Sum (DeferredIntegralSum: 16B) + Avg (16B) + mult (8B) widens each row from
    //    16B to 52B (uncapped 26 MB > 10 MB). When CBO cannot prove >=2x net byte shrinkage
    //    (ratio 0.4 -> 10.4 MB > 4 MB), ONLY the build side rolls back while the probe side pushes.
    val bigFact = statsPlan(10000000, 16, fk -> Some(colStat(10000)), fv -> None)
    val narrowDimHighNdv = StatsTestPlan(
      Seq(dk, dv), rowCount = 500000,
      attributeStats = AttributeMap(Seq(dk -> colStat(200000), dv -> colStat(100))),
      size = Some(BigInt(8L * 1024 * 1024)))
    withPushConf(ratio = 0.5, broadcastThreshold = 10L * 1024 * 1024) {
      val qBudget = bigFact.join(narrowDimHighNdv, Inner, Some(fk === dk))
        .groupBy(fk)(sum(fv).as("sf"), sum(dv).as("sd"), avg(dv).as("ad")).analyze
      val optBudget = applyPushRules(qBudget)
      val jBudget = optBudget.collectFirst { case j: Join => j }.get
      assert(jBudget.left.isInstanceOf[PartialAggregate],
        s"probe side should still push when build side rolls back:\n$optBudget")
      assert(!jBudget.right.exists(_.isInstanceOf[PartialAggregate]),
        s"inflating broadcast build side must roll back:\n$optBudget")
    }

    // 2. Non-DPP build-side flip guard: pushing COUNT(wide_str) narrows probe `wideFact`
    //    (14.8 MB -> ~4 MB) below `dim` (6.4 MB), which would flip BHJ build side from right
    //    to left and break ordinary ReuseExchange. Rejected even with no DPP filter.
    val wideStr = AttributeReference("comment", StringType)()
    val wideColStat = ColumnStat(
      distinctCount = Some(100000), avgLen = Some(50), maxLen = Some(50), nullCount = Some(0))
    val wideFact = StatsTestPlan(
      Seq(fk, wideStr), rowCount = 200000,
      attributeStats = AttributeMap(Seq(fk -> colStat(1000), wideStr -> wideColStat)),
      size = Some(14800000))
    val plainDim = StatsTestPlan(
      Seq(dk, d2), rowCount = 400000,
      attributeStats = AttributeMap(Seq(dk -> colStat(1000), d2 -> colStat(10))),
      size = Some(6400000))
    withPushConf(ratio = 1.0, broadcastThreshold = 10L * 1024 * 1024) {
      val qNoDppFlip = wideFact.join(plainDim, Inner, Some(fk === dk))
        .groupBy(d2)(d2, count(wideStr).as("cnt")).analyze
      assert(partialAggs(applyPushRules(qNoDppFlip)).isEmpty,
        s"must not flip BHJ build side even without DPP:\n${applyPushRules(qNoDppFlip)}")
    }

    // 3. Duplicate aggregate expressions preserve distinct resultIds and FUNC_ALIAS tags while
    //    sharing a single pushed partial buffer.
    val smjL = statsPlan(100000, 16, fk -> Some(colStat(100)), fv -> None)
    val smjR = statsPlan(100000, 16, dk -> Some(colStat(100)))
    val avgFn1 = Average(fv)
    avgFn1.setTagValue(FunctionRegistry.FUNC_ALIAS, "avg")
    val avgFn2 = Average(fv)
    avgFn2.setTagValue(FunctionRegistry.FUNC_ALIAS, "mean")
    val ae1 = AggregateExpression(avgFn1, Complete, isDistinct = false)
    val ae2 = AggregateExpression(avgFn2, Complete, isDistinct = false)
    val qDupAgg = Aggregate(
      Seq(fk), Seq(fk, Alias(ae1, "a1")(), Alias(ae2, "a2")()),
      Join(smjL, smjR, Inner, Some(fk === dk), JoinHint.NONE))
    withPushConf(ratio = 0.5) {
      val optDup = applyPushRules(qDupAgg)
      val finalAgg = optDup.collectFirst { case a: Aggregate => a }.get
      val rewrittenAes = finalAgg.aggregateExpressions.flatMap(_.collect {
        case ae: AggregateExpression => ae
      })
      assert(rewrittenAes.size === 2)
      assert(rewrittenAes(0).resultId !== rewrittenAes(1).resultId)
      assert(rewrittenAes(0).resultId === ae1.resultId)
      assert(rewrittenAes(1).resultId === ae2.resultId)
      assert(rewrittenAes(0).aggregateFunction.prettyName == "merge_avg")
      assert(rewrittenAes(1).aggregateFunction.prettyName == "merge_mean")
      // Only one partial_avg buffer was pushed into the left PartialAggregate.
      val leftPa = optDup.collectFirst { case j: Join => j.left.asInstanceOf[PartialAggregate] }.get
      assert(leftPa.aggregateExpressions.size === 1)
    }

    // 4. hasDirectPartialAggregate looks through Filter, Sort, Repartition,
    //    RepartitionByExpression, and RebalancePartitions.
    val paLeaf = PartialAggregate(Seq(fk), Nil, Nil, LocalRelation(fk, fv))
    val wrappedPlans = Seq(
      Filter(fk > 0, paLeaf),
      Sort(Seq(fk.asc), global = false, paLeaf),
      Repartition(4, shuffle = true, paLeaf),
      RepartitionByExpression(Seq(fk), paLeaf, Some(4)),
      RebalancePartitions(Seq(fk), paLeaf))
    wrappedPlans.foreach { wrapped =>
      assert(JoinPushdownGuard.hasDirectPartialAggregate(wrapped),
        s"expected hasDirectPartialAggregate == true for $wrapped")
    }
  }
}
