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

package org.apache.spark.sql.catalyst.expressions.aggregate

import org.apache.spark.{SparkArithmeticException, SparkFunSuite}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.FunctionRegistry
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

class SplittableAggregateSuite extends SparkFunSuite with SQLHelper {

  private def pushable(fn: AggregateFunction): SplittableAggregate =
    SplittableAggregate.unapply(AggregateExpression(fn, Complete, isDistinct = false)).get

  private def mergePartial(
      fn: AggregateFunction,
      bufs: Seq[Attribute],
      mults: Seq[Expression]): MergeBuffer = {
    val ae = AggregateExpression(fn, Complete, isDistinct = false)
    pushable(fn).rewriteMerged(ae, Some(bufs), mults)
      .asInstanceOf[AggregateExpression].aggregateFunction.asInstanceOf[MergeBuffer]
  }

  private def evalMergedPartial(
      mb: MergeBuffer,
      inputSchema: Seq[Attribute],
      leftBuf: Seq[Any],
      rightRow: Seq[Any]): Seq[Any] = {
    val row = InternalRow.fromSeq(leftBuf ++ rightRow)
    val fullSchema = mb.aggBufferAttributes ++ inputSchema
    mb.updateExpressions.map(BindReferences.bindReference(_, fullSchema).eval(row))
  }

  test("try_avg(DECIMAL) count scaling follows session ANSI/LEGACY mode without null NPE") {
    val decType = DecimalType(20, 2)
    val sumType = DecimalType(30, 2)
    val sumIn = AttributeReference("sum", sumType, nullable = true)()
    val countIn = AttributeReference("count", LongType, nullable = false)()
    val multIn = AttributeReference("m", LongType, nullable = false)()
    val inputSchema = Seq(sumIn, countIn, multIn)
    val overflowRow = Seq(Decimal(0L, 30, 2), 4000000000L, 4000000000L)
    val addOverflowRow = Seq(Decimal(0L, 30, 2), 1L, 1L)

    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val tryAvg = Average(Literal.create(null, decType), EvalMode.TRY)
      val mb = mergePartial(tryAvg, Seq(sumIn, countIn), Seq(multIn))
      val eMul = intercept[SparkArithmeticException] {
        evalMergedPartial(mb, inputSchema, Seq(Decimal(0L, 30, 2), 0L), overflowRow)
      }
      assert(eMul.getCondition === "ARITHMETIC_OVERFLOW")
      val eAdd = intercept[SparkArithmeticException] {
        evalMergedPartial(mb, inputSchema, Seq(Decimal(0L, 30, 2), Long.MaxValue), addOverflowRow)
      }
      assert(eAdd.getCondition === "ARITHMETIC_OVERFLOW")
    }

    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      val tryAvg = Average(Literal.create(null, decType), EvalMode.TRY)
      val mb = mergePartial(tryAvg, Seq(sumIn, countIn), Seq(multIn))
      val evalBound = BindReferences.bindReference(mb.evaluateExpression, mb.aggBufferAttributes)
      val updatedMulBuf =
        evalMergedPartial(mb, inputSchema, Seq(Decimal(0L, 30, 2), 0L), overflowRow)
      assert(evalBound.eval(InternalRow.fromSeq(updatedMulBuf)) === Decimal(0L, 24, 6))
      val updatedAddBuf =
        evalMergedPartial(mb, inputSchema, Seq(Decimal(0L, 30, 2), Long.MaxValue), addOverflowRow)
      assert(updatedAddBuf(1) === Long.MinValue)
      assert(evalBound.eval(InternalRow.fromSeq(updatedAddBuf)) === Decimal(0L, 24, 6))
    }
  }

  test("DeferredIntegralSum scale128 overflow latching, cancellation, and chained mults") {
    val loIn = AttributeReference("lo", LongType, nullable = true)()
    val hiIn = AttributeReference("hi", LongType, nullable = true)()
    val multIn = AttributeReference("m", LongType, nullable = false)()
    val multIn2 = AttributeReference("m2", LongType, nullable = false)()
    val inputSchema = Seq(loIn, hiIn, multIn)

    Seq(EvalMode.ANSI, EvalMode.TRY).foreach { mode =>
      val sumFn = Sum(Literal.create(null, LongType), NumericEvalContext(mode))
      val mb = mergePartial(sumFn, Seq(loIn, hiIn), Seq(multIn))
      val evalBound = BindReferences.bindReference(mb.evaluateExpression, mb.aggBufferAttributes)

      val ovfPos = evalMergedPartial(
        mb, inputSchema, Seq(null, 0L), Seq(0L, Long.MaxValue, 2L))
      assert(ovfPos(0) != null && ovfPos(1) == null)
      val ovfNeg = evalMergedPartial(
        mb, inputSchema, Seq(null, 0L), Seq(0L, Long.MinValue, 2L))
      assert(ovfNeg(0) != null && ovfNeg(1) == null)

      val boundaryM = (1L << 62) + 1L
      val afterNeg = evalMergedPartial(
        mb, inputSchema, Seq(null, 0L), Seq(-1L, -2L, boundaryM))
      assert(afterNeg === Seq(-boundaryM, -boundaryM - 1L))
      val afterCancel = evalMergedPartial(
        mb, inputSchema, afterNeg, Seq(1L, 1L, boundaryM))
      assert(afterCancel === Seq(0L, 0L))
      assert(evalBound.eval(InternalRow.fromSeq(afterCancel)) === 0L)

      // Scaling an empty buffer `(null, 0L)` and merging with a normal buffer preserves normal sum.
      val afterEmpty = evalMergedPartial(mb, inputSchema, Seq(null, 0L), Seq(null, 0L, 7L))
      assert(afterEmpty === Seq(null, 0L))
      val afterReal = evalMergedPartial(mb, inputSchema, afterEmpty, Seq(10L, 0L, 3L))
      assert(evalBound.eval(InternalRow.fromSeq(afterReal)) === 30L)

      Seq(ovfPos, ovfNeg).foreach { buf =>
        if (mode == EvalMode.ANSI) {
          val err = intercept[SparkArithmeticException] {
            evalBound.eval(InternalRow.fromSeq(buf))
          }
          assert(err.getCondition === "ARITHMETIC_OVERFLOW")
        } else {
          assert(evalBound.eval(InternalRow.fromSeq(buf)) === null)
        }
      }
    }

    val sumAnsi = Sum(Literal.create(null, LongType), NumericEvalContext(EvalMode.ANSI))
    val mbChain = mergePartial(sumAnsi, Seq(loIn, hiIn), Seq(multIn, multIn2))
    assert(mbChain.toString.contains("mult=[m#"))
    val evalChain =
      BindReferences.bindReference(mbChain.evaluateExpression, mbChain.aggBufferAttributes)
    val chainSchema = Seq(loIn, hiIn, multIn, multIn2)
    val c1 = evalMergedPartial(
      mbChain, chainSchema, Seq(null, 0L), Seq(Long.MaxValue, 0L, 3L, 5L))
    val c2 = evalMergedPartial(
      mbChain, chainSchema, c1, Seq(-Long.MaxValue, -1L, 3L, 5L))
    assert(evalChain.eval(InternalRow.fromSeq(c2)) === 0L)
  }

  test("scaleDecimal p<38 latches null in update and throws only in ANSI evaluate") {
    val dec10 = DecimalType(10, 2)
    val sum20 = DecimalType(20, 2)
    val sumIn = AttributeReference("sum", sum20, nullable = true)()
    val emptyIn = AttributeReference("isEmpty", BooleanType, nullable = false)()
    val multIn = AttributeReference("m", LongType, nullable = false)()
    val bigSum20 = Decimal(BigDecimal("999999999999999999.00"), 20, 2)

    Seq(EvalMode.ANSI, EvalMode.TRY, EvalMode.LEGACY).foreach { mode =>
      val sumFn = Sum(Literal.create(null, dec10), NumericEvalContext(mode))
      val mb = mergePartial(sumFn, Seq(sumIn, emptyIn), Seq(multIn))
      val evalBound = BindReferences.bindReference(mb.evaluateExpression, mb.aggBufferAttributes)
      val updated = evalMergedPartial(
        mb, Seq(sumIn, emptyIn, multIn),
        Seq(Decimal(0L, 20, 2), true), Seq(bigSum20, false, 10L))
      assert(updated === Seq(null, false))
      if (mode == EvalMode.ANSI) {
        val err = intercept[SparkArithmeticException](evalBound.eval(InternalRow.fromSeq(updated)))
        assert(err.getCondition === "ARITHMETIC_OVERFLOW")
      } else {
        assert(evalBound.eval(InternalRow.fromSeq(updated)) === null)
      }
    }
  }

  test("Count multiplicity scaling and add overflow follow session ANSI/LEGACY mode") {
    val cntIn = AttributeReference("cnt", LongType, nullable = false)()
    val multIn = AttributeReference("m", LongType, nullable = false)()
    val cntAe = AggregateExpression(Count(Literal(1)), Complete, isDistinct = false)
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val rewritten = pushable(Count(Literal(1)))
        .rewriteMerged(cntAe, Some(Seq(cntIn)), Seq(multIn))
      val sumFn = rewritten.collectFirst { case s: Sum => s }.get
      val updateExpr = BindReferences.bindReference(
        sumFn.updateExpressions.head, sumFn.aggBufferAttributes ++ Seq(cntIn, multIn))
      val eMul = intercept[SparkArithmeticException] {
        updateExpr.eval(InternalRow(0L, 4000000000L, 4000000000L))
      }
      assert(eMul.getCondition === "ARITHMETIC_OVERFLOW")
      val eAdd = intercept[SparkArithmeticException] {
        updateExpr.eval(InternalRow(Long.MaxValue, 1L, 1L))
      }
      assert(eAdd.getCondition === "ARITHMETIC_OVERFLOW")
    }
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      val rewritten = pushable(Count(Literal(1)))
        .rewriteMerged(cntAe, Some(Seq(cntIn)), Seq(multIn))
      val sumFn = rewritten.collectFirst { case s: Sum => s }.get
      val updateExpr = BindReferences.bindReference(
        sumFn.updateExpressions.head, sumFn.aggBufferAttributes ++ Seq(cntIn, multIn))
      assert(updateExpr.eval(InternalRow(0L, 4000000000L, 4000000000L)) ===
        4000000000L * 4000000000L)
      assert(updateExpr.eval(InternalRow(Long.MaxValue, 1L, 1L)) === Long.MinValue)
    }
  }

  test("Explicit single-row lift via rewriteMerged for DeferredIntegralSum and Decimal Sum/Avg") {
    val multIn = AttributeReference("m", LongType, nullable = false)()
    val longCol = AttributeReference("lv", LongType, nullable = true)()
    val decCol = AttributeReference("decv", DecimalType(10, 2), nullable = true)()
    val decNonNull = AttributeReference("decv_nn", DecimalType(10, 2), nullable = false)()

    def singleRowMb(fn: AggregateFunction): MergeBuffer = {
      val ae = AggregateExpression(fn, Complete, isDistinct = false)
      pushable(fn).rewriteMerged(ae, None, Seq(multIn))
        .asInstanceOf[AggregateExpression].aggregateFunction.asInstanceOf[MergeBuffer]
    }

    // DeferredIntegralSum single-row lift with cancellation and null handling.
    val disSingle = singleRowMb(Sum(longCol, NumericEvalContext(EvalMode.ANSI)))
    assert(disSingle.fromSingleRow && disSingle.mults == Seq(multIn))
    assert(disSingle.aggBufferAttributes.size === 2)
    val evalDisSingle = BindReferences.bindReference(
      disSingle.evaluateExpression, disSingle.aggBufferAttributes)
    val s1 = evalMergedPartial(
      disSingle, Seq(longCol, multIn), Seq(null, 0L), Seq(Long.MaxValue, 4L))
    val s2 = evalMergedPartial(
      disSingle, Seq(longCol, multIn), s1, Seq(-Long.MaxValue, 4L))
    val s3 = evalMergedPartial(
      disSingle, Seq(longCol, multIn), s2, Seq(null, 4L))
    assert(evalDisSingle.eval(InternalRow.fromSeq(s3)) === 0L)

    // Sum(Decimal) nullable and non-nullable single-row lift.
    val sumDecNull = singleRowMb(Sum(decCol, NumericEvalContext(EvalMode.ANSI)))
    val sd1 = evalMergedPartial(
      sumDecNull, Seq(decCol, multIn), Seq(Decimal(0L, 20, 2), true), Seq(null, 3L))
    assert(sd1 === Seq(Decimal(0L, 20, 2), true))
    val sd2 = evalMergedPartial(
      sumDecNull, Seq(decCol, multIn), sd1, Seq(Decimal(BigDecimal("12.50"), 10, 2), 3L))
    assert(sd2 === Seq(Decimal(BigDecimal("37.50"), 20, 2), false))

    val sumDecNn = singleRowMb(Sum(decNonNull, NumericEvalContext(EvalMode.ANSI)))
    val sdNn = evalMergedPartial(
      sumDecNn, Seq(decNonNull, multIn), Seq(Decimal(0L, 20, 2), true),
      Seq(Decimal(BigDecimal("5.00"), 10, 2), 4L))
    assert(sdNn === Seq(Decimal(BigDecimal("20.00"), 20, 2), false))

    // Average(Decimal) nullable and non-nullable single-row lift.
    val avgDecNull = singleRowMb(Average(decCol, EvalMode.ANSI))
    val a1 = evalMergedPartial(
      avgDecNull, Seq(decCol, multIn), Seq[Any](Decimal(0L, 20, 2), 0L), Seq[Any](null, 3L))
    assert(a1 === Seq[Any](Decimal(0L, 20, 2), 0L))
    val a2 = evalMergedPartial(
      avgDecNull, Seq(decCol, multIn), a1, Seq[Any](Decimal(BigDecimal("10.00"), 10, 2), 3L))
    assert(a2 === Seq[Any](Decimal(BigDecimal("30.00"), 20, 2), 3L))

    val avgDecNn = singleRowMb(Average(decNonNull, EvalMode.ANSI))
    assert(evalMergedPartial(
      avgDecNn, Seq(decNonNull, multIn), Seq[Any](Decimal(0L, 20, 2), 0L),
      Seq[Any](Decimal(BigDecimal("2.50"), 10, 2), 4L)) ===
      Seq[Any](Decimal(BigDecimal("10.00"), 20, 2), 4L))
  }

  test("Bitwise aggregate pushability and tag preservation") {
    val longCol = AttributeReference("lv", LongType, nullable = true)()
    val cntIn = AttributeReference("cnt", LongType, nullable = false)()
    val multIn = AttributeReference("m", LongType, nullable = false)()

    assert(!pushable(BitAndAgg(longCol)).needsMultiplicity)
    assert(!pushable(BitOrAgg(longCol)).needsMultiplicity)
    assert(SplittableAggregate.unapply(
      AggregateExpression(BitXorAgg(longCol), Complete, isDistinct = false)).isEmpty)

    val taggedCount = Count(Literal(1))
    taggedCount.setTagValue(FunctionRegistry.FUNC_ALIAS, "my_cnt")
    val cntAe = AggregateExpression(taggedCount, Complete, isDistinct = false)
    val rewritten = pushable(taggedCount).rewriteMerged(cntAe, Some(Seq(cntIn)), Seq(multIn))
    val scaledMul = rewritten.collectFirst { case m: Multiply => m }.get
    assert(scaledMul.getTagValue(FunctionRegistry.FUNC_ALIAS) === Some("my_cnt"))
  }

  test("rewriteMerged emits standard SQL expressions and reserves MergeBuffer for Decimal/ANSI") {
    val intCol = AttributeReference("iv", IntegerType, nullable = true)()
    val dblCol = AttributeReference("dv", DoubleType, nullable = true)()
    val decCol = AttributeReference("decv", DecimalType(10, 2), nullable = true)()
    val bufInt = AttributeReference("buf_i", IntegerType, nullable = true)()
    val bufValSet = AttributeReference("buf_vs", BooleanType, nullable = true)()
    val bufLng = AttributeReference("buf_l", LongType, nullable = true)()
    val bufCnt = AttributeReference("buf_c", LongType, nullable = false)()
    val bufDbl = AttributeReference("buf_d", DoubleType, nullable = true)()
    val bufDec = AttributeReference("buf_dec", DecimalType(20, 2), nullable = true)()
    val bufEmpty = AttributeReference("buf_e", BooleanType, nullable = false)()
    val multIn = AttributeReference("m", LongType, nullable = false)()

    def rewrite(
        fn: SplittableAggregate,
        bufs: Option[Seq[Attribute]],
        mults: Seq[Expression]): Expression = {
      val ae = AggregateExpression(fn, Complete, isDistinct = false)
      fn.rewriteMerged(ae, bufs, mults)
    }

    // 1. Idempotent aggregates emit standard Min/Max/First/Last/BitAndAgg/BitOrAgg (no
    //    MergeBuffer).
    Seq(
      Min(intCol) -> Seq(bufInt),
      Max(intCol) -> Seq(bufInt),
      First(intCol, ignoreNulls = false) -> Seq(bufInt, bufValSet),
      First(intCol, ignoreNulls = true) -> Seq(bufInt, bufValSet),
      Last(intCol, ignoreNulls = false) -> Seq(bufInt, bufValSet),
      BitAndAgg(intCol) -> Seq(bufInt),
      BitOrAgg(intCol) -> Seq(bufInt)
    ).foreach { case (fn, bufs) =>
      val rewritten = rewrite(fn, Some(bufs), Seq(multIn))
      assert(!rewritten.exists(_.isInstanceOf[MergeBuffer]), s"unexpected MergeBuffer: $rewritten")
      assert(rewritten.asInstanceOf[AggregateExpression].aggregateFunction.getClass == fn.getClass)
    }

    // 2. Count emits standard Coalesce(Sum(...), 0L) with nullable = false (no MergeBuffer).
    val cntBuf = rewrite(Count(Literal(1)), Some(Seq(bufCnt)), Seq(multIn))
    assert(!cntBuf.exists(_.isInstanceOf[MergeBuffer]) && !cntBuf.nullable)
    assert(cntBuf.isInstanceOf[Coalesce] && cntBuf.exists(_.isInstanceOf[Sum]))
    val cntSingle = rewrite(Count(Seq(intCol)), None, Seq(multIn))
    assert(!cntSingle.exists(_.isInstanceOf[MergeBuffer]) && !cntSingle.nullable)
    assert(cntSingle.isInstanceOf[Coalesce] && cntSingle.exists(_.isInstanceOf[If]))

    // 3. Double Sum, Legacy Integral Sum, and non-Decimal Average emit standard SQL expressions.
    val sumDbl = rewrite(Sum(dblCol, NumericEvalContext(EvalMode.ANSI)), Some(Seq(bufDbl)),
      Seq(multIn))
    assert(!sumDbl.exists(_.isInstanceOf[MergeBuffer]))
    assert(sumDbl.asInstanceOf[AggregateExpression].aggregateFunction.isInstanceOf[Sum])

    val sumLegacy = rewrite(Sum(intCol, NumericEvalContext(EvalMode.LEGACY)), Some(Seq(bufLng)),
      Seq(multIn))
    assert(!sumLegacy.exists(_.isInstanceOf[MergeBuffer]))
    assert(sumLegacy.asInstanceOf[AggregateExpression].aggregateFunction.isInstanceOf[Sum])

    val avgInt = rewrite(Average(intCol, EvalMode.ANSI), Some(Seq(bufDbl, bufCnt)), Seq(multIn))
    assert(!avgInt.exists(_.isInstanceOf[MergeBuffer]) && avgInt.isInstanceOf[Divide])
    val avgAes = avgInt.collect { case ae: AggregateExpression => ae }
    assert(avgAes.size === 2 && avgAes(0).resultId != avgAes(1).resultId)
    assert(avgAes.forall(_.aggregateFunction.isInstanceOf[Sum]))

    // 4. Decimal Sum/Average and ANSI/TRY integral Sum use MergeBuffer.
    val sumAnsi = rewrite(Sum(intCol, NumericEvalContext(EvalMode.ANSI)),
      Some(Seq(bufLng, bufLng.newInstance())), Seq(multIn))
    assert(sumAnsi.exists(_.isInstanceOf[MergeBuffer]))
    val sumDec = rewrite(Sum(decCol, NumericEvalContext(EvalMode.ANSI)),
      Some(Seq(bufDec, bufEmpty)), Seq(multIn))
    assert(sumDec.exists(_.isInstanceOf[MergeBuffer]))
    val avgDec = rewrite(Average(decCol, EvalMode.ANSI), Some(Seq(bufDec, bufCnt)), Seq(multIn))
    assert(avgDec.exists(_.isInstanceOf[MergeBuffer]))
  }
}
