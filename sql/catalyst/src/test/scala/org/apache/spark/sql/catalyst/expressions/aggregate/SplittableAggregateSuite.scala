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

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.{SparkArithmeticException, SparkFunSuite}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.FunctionRegistry
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

class SplittableAggregateSuite extends SparkFunSuite with SQLHelper {

  private def pushable(fn: AggregateFunction): SplittableAggregate =
    SplittableAggregate.unapply(AggregateExpression(fn, Complete, isDistinct = false)).get

  private def evalMergedPartial(
      mb: MergeBuffer,
      materialized: Seq[(Attribute, Expression)],
      inputSchema: Seq[Attribute],
      leftBuf: Seq[Any],
      rightRow: Seq[Any]): Seq[Any] = {
    val matVals = materialized.map { case (_, expr) =>
      BindReferences.bindReference(expr, inputSchema).eval(InternalRow.fromSeq(rightRow))
    }
    val row = InternalRow.fromSeq(leftBuf ++ rightRow ++ matVals)
    val fullSchema = mb.aggBufferAttributes ++ inputSchema ++ materialized.map(_._1)
    mb.updateExpressions.map(BindReferences.bindReference(_, fullSchema).eval(row))
  }

  private def materializeCapture()
      : (ArrayBuffer[(Attribute, Expression)], Expression => Attribute) = {
    val buf = ArrayBuffer.empty[(Attribute, Expression)]
    val fn: Expression => Attribute = { expr =>
      val a = AttributeReference(s"_m${buf.size}", expr.dataType, expr.nullable)()
      buf += (a -> expr)
      a
    }
    (buf, fn)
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
      val (mats, matFn) = materializeCapture()
      val tryAvg = Average(Literal.create(null, decType), EvalMode.TRY)
      val mb = pushable(tryAvg).mergeFromPartial(Seq(sumIn, countIn), Seq(multIn), matFn)
        .asInstanceOf[MergeBuffer]
      val eMul = intercept[SparkArithmeticException] {
        evalMergedPartial(mb, mats.toSeq, inputSchema, Seq(Decimal(0L, 30, 2), 0L), overflowRow)
      }
      assert(eMul.getCondition === "ARITHMETIC_OVERFLOW")
      val eAdd = intercept[SparkArithmeticException] {
        evalMergedPartial(
          mb, mats.toSeq, inputSchema, Seq(Decimal(0L, 30, 2), Long.MaxValue), addOverflowRow)
      }
      assert(eAdd.getCondition === "ARITHMETIC_OVERFLOW")
    }

    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      val (mats, matFn) = materializeCapture()
      val tryAvg = Average(Literal.create(null, decType), EvalMode.TRY)
      val mb = pushable(tryAvg).mergeFromPartial(Seq(sumIn, countIn), Seq(multIn), matFn)
        .asInstanceOf[MergeBuffer]
      val evalBound = BindReferences.bindReference(mb.evaluateExpression, mb.aggBufferAttributes)
      val updatedMulBuf =
        evalMergedPartial(mb, mats.toSeq, inputSchema, Seq(Decimal(0L, 30, 2), 0L), overflowRow)
      assert(evalBound.eval(InternalRow.fromSeq(updatedMulBuf)) === Decimal(0L, 24, 6))
      val updatedAddBuf = evalMergedPartial(
        mb, mats.toSeq, inputSchema, Seq(Decimal(0L, 30, 2), Long.MaxValue), addOverflowRow)
      assert(updatedAddBuf(1) === Long.MinValue)
      assert(evalBound.eval(InternalRow.fromSeq(updatedAddBuf)) === Decimal(0L, 24, 6))
    }
  }

  test("DeferredIntegralSum scale128 overflow latching, cancellation, and chained mults") {
    val loIn = AttributeReference("lo", LongType, nullable = false)()
    val hiIn = AttributeReference("hi", LongType, nullable = true)()
    val emptyIn = AttributeReference("isEmpty", BooleanType, nullable = false)()
    val multIn = AttributeReference("m", LongType, nullable = false)()
    val multIn2 = AttributeReference("m2", LongType, nullable = false)()
    val inputSchema = Seq(loIn, hiIn, emptyIn, multIn)

    Seq(EvalMode.ANSI, EvalMode.TRY).foreach { mode =>
      val (mats, matFn) = materializeCapture()
      val sumFn = Sum(Literal.create(null, LongType), NumericEvalContext(mode))
      val mb = pushable(sumFn).mergeFromPartial(Seq(loIn, hiIn, emptyIn), Seq(multIn), matFn)
        .asInstanceOf[MergeBuffer]
      assert(mats.size === 1)
      val evalBound = BindReferences.bindReference(mb.evaluateExpression, mb.aggBufferAttributes)

      val ovfPos = evalMergedPartial(
        mb, mats.toSeq, inputSchema, Seq(0L, 0L, true), Seq(0L, Long.MaxValue, false, 2L))
      assert(ovfPos(1) === null && ovfPos(2) === false)
      val ovfNeg = evalMergedPartial(
        mb, mats.toSeq, inputSchema, Seq(0L, 0L, true), Seq(0L, Long.MinValue, false, 2L))
      assert(ovfNeg(1) === null && ovfNeg(2) === false)

      val boundaryM = (1L << 62) + 1L
      val afterNeg = evalMergedPartial(
        mb, mats.toSeq, inputSchema, Seq(0L, 0L, true), Seq(-1L, -2L, false, boundaryM))
      assert(afterNeg === Seq(-boundaryM, -boundaryM - 1L, false))
      val afterCancel = evalMergedPartial(
        mb, mats.toSeq, inputSchema, afterNeg, Seq(1L, 1L, false, boundaryM))
      assert(afterCancel === Seq(0L, 0L, false))
      assert(evalBound.eval(InternalRow.fromSeq(afterCancel)) === 0L)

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

    // Chained multiplicities Seq(m1, m2) never overflow m1 * m2 on empty/zero buffers and cancel.
    val (mats2, matFn2) = materializeCapture()
    val sumAnsi = Sum(Literal.create(null, LongType), NumericEvalContext(EvalMode.ANSI))
    val mbChain = pushable(sumAnsi)
      .mergeFromPartial(Seq(loIn, hiIn, emptyIn), Seq(multIn, multIn2), matFn2)
      .asInstanceOf[MergeBuffer]
    val evalChain =
      BindReferences.bindReference(mbChain.evaluateExpression, mbChain.aggBufferAttributes)
    val chainSchema = Seq(loIn, hiIn, emptyIn, multIn, multIn2)
    val c1 = evalMergedPartial(
      mbChain, mats2.toSeq, chainSchema, Seq(0L, 0L, true),
      Seq(Long.MaxValue, 0L, false, 3L, 5L))
    val c2 = evalMergedPartial(
      mbChain, mats2.toSeq, chainSchema, c1, Seq(-Long.MaxValue, -1L, false, 3L, 5L))
    assert(evalChain.eval(InternalRow.fromSeq(c2)) === 0L)
  }

  test("scaleDecimal p<38, Count overflow, native Sum, bitwise pushability, and tags") {
    val dec10 = DecimalType(10, 2)
    val sum20 = DecimalType(20, 2)
    val sumIn = AttributeReference("sum", sum20, nullable = true)()
    val emptyIn = AttributeReference("isEmpty", BooleanType, nullable = false)()
    val multIn = AttributeReference("m", LongType, nullable = false)()
    val bigSum20 = Decimal(BigDecimal("999999999999999999.00"), 20, 2)

    // 1. scaleDecimal p<38 overflow latches null in update and throws only in ANSI evaluate.
    Seq(EvalMode.ANSI, EvalMode.TRY, EvalMode.LEGACY).foreach { mode =>
      val (mats, matFn) = materializeCapture()
      val sumFn = Sum(Literal.create(null, dec10), NumericEvalContext(mode))
      val mb = pushable(sumFn).mergeFromPartial(Seq(sumIn, emptyIn), Seq(multIn), matFn)
        .asInstanceOf[MergeBuffer]
      assert(mats.size === 1)
      val evalBound = BindReferences.bindReference(mb.evaluateExpression, mb.aggBufferAttributes)
      val updated = evalMergedPartial(
        mb, mats.toSeq, Seq(sumIn, emptyIn, multIn),
        Seq(Decimal(0L, 20, 2), true), Seq(bigSum20, false, 10L))
      assert(updated === Seq(null, false))
      if (mode == EvalMode.ANSI) {
        val err = intercept[SparkArithmeticException](evalBound.eval(InternalRow.fromSeq(updated)))
        assert(err.getCondition === "ARITHMETIC_OVERFLOW")
      } else {
        assert(evalBound.eval(InternalRow.fromSeq(updated)) === null)
      }
    }

    // 2. Count multiplicity scaling & add overflow: ANSI throws ARITHMETIC_OVERFLOW, LEGACY wraps.
    val cntIn = AttributeReference("cnt", LongType, nullable = false)()
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val (mats, matFn) = materializeCapture()
      val mb = pushable(Count(Literal(1))).mergeFromPartial(Seq(cntIn), Seq(multIn), matFn)
        .asInstanceOf[MergeBuffer]
      val eMul = intercept[SparkArithmeticException] {
        evalMergedPartial(
          mb, mats.toSeq, Seq(cntIn, multIn), Seq(0L), Seq(4000000000L, 4000000000L))
      }
      assert(eMul.getCondition === "ARITHMETIC_OVERFLOW")
      val eAdd = intercept[SparkArithmeticException] {
        evalMergedPartial(mb, mats.toSeq, Seq(cntIn, multIn), Seq(Long.MaxValue), Seq(1L, 1L))
      }
      assert(eAdd.getCondition === "ARITHMETIC_OVERFLOW")
    }
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      val (mats, matFn) = materializeCapture()
      val mb = pushable(Count(Literal(1))).mergeFromPartial(Seq(cntIn), Seq(multIn), matFn)
        .asInstanceOf[MergeBuffer]
      assert(evalMergedPartial(
        mb, mats.toSeq, Seq(cntIn, multIn), Seq(0L), Seq(4000000000L, 4000000000L)) ===
        Seq(4000000000L * 4000000000L))
      assert(evalMergedPartial(
        mb, mats.toSeq, Seq(cntIn, multIn), Seq(Long.MaxValue), Seq(1L, 1L)) ===
        Seq(Long.MinValue))
    }

    // 3. Single-row scaling: ANSI Long skips scale128HighExact; LEGACY Long and Double emit native
    //    Sum(x * m); BitAndAgg/BitOrAgg are idempotent pushable while BitXorAgg is rejected.
    val longCol = AttributeReference("lv", LongType, nullable = true)()
    val doubleCol = AttributeReference("dv", DoubleType, nullable = true)()
    val (_, inMat) = materializeCapture()
    val (_, bufMat) = materializeCapture()
    val disSingle = pushable(Sum(longCol, NumericEvalContext(EvalMode.ANSI)))
      .scaleSingleRow(Seq(multIn), inMat, bufMat).asInstanceOf[MergeBuffer]
    assert(!disSingle.updateExpressions.exists(_.exists {
      case s: StaticInvoke if s.functionName == "scale128HighExact" => true
      case _ => false
    }))
    val legacySingle = pushable(Sum(longCol, NumericEvalContext(EvalMode.LEGACY)))
      .scaleSingleRow(Seq(multIn), inMat, bufMat)
    assert(legacySingle.isInstanceOf[Sum] && !legacySingle.isInstanceOf[MergeBuffer])
    val doubleSingle = pushable(Sum(doubleCol, NumericEvalContext(EvalMode.ANSI)))
      .scaleSingleRow(Seq(multIn), inMat, bufMat)
    assert(doubleSingle.isInstanceOf[Sum] && !doubleSingle.isInstanceOf[MergeBuffer])

    assert(!pushable(BitAndAgg(longCol)).needsMultiplicity)
    assert(!pushable(BitOrAgg(longCol)).needsMultiplicity)
    assert(SplittableAggregate.unapply(
      AggregateExpression(BitXorAgg(longCol), Complete, isDistinct = false)).isEmpty)

    val taggedCount = Count(Literal(1))
    taggedCount.setTagValue(FunctionRegistry.FUNC_ALIAS, "my_cnt")
    val mbTagged = pushable(taggedCount).mergeFromPartial(Seq(cntIn), Seq(multIn), bufMat)
      .asInstanceOf[MergeBuffer]
    val scaledMul = mbTagged.updateExpressions.head.collectFirst { case m: Multiply => m }.get
    assert(scaledMul.getTagValue(FunctionRegistry.FUNC_ALIAS) === Some("my_cnt"))
  }
}
