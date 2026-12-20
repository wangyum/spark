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
      mults: Seq[Expression]): MergeBuffer =
    pushable(fn).mergeScaled(Some(bufs), mults).asInstanceOf[MergeBuffer]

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

  test("scaleDecimal p<38, Count overflow, unified single-row lift, bitwise pushability, tags") {
    val dec10 = DecimalType(10, 2)
    val sum20 = DecimalType(20, 2)
    val sumIn = AttributeReference("sum", sum20, nullable = true)()
    val emptyIn = AttributeReference("isEmpty", BooleanType, nullable = false)()
    val multIn = AttributeReference("m", LongType, nullable = false)()
    val bigSum20 = Decimal(BigDecimal("999999999999999999.00"), 20, 2)

    // 1. scaleDecimal p<38 overflow latches null in update and throws only in ANSI evaluate.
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

    // 2. Count multiplicity scaling & add overflow: ANSI throws ARITHMETIC_OVERFLOW, LEGACY wraps.
    val cntIn = AttributeReference("cnt", LongType, nullable = false)()
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val mb = mergePartial(Count(Literal(1)), Seq(cntIn), Seq(multIn))
      val eMul = intercept[SparkArithmeticException] {
        evalMergedPartial(mb, Seq(cntIn, multIn), Seq(0L), Seq(4000000000L, 4000000000L))
      }
      assert(eMul.getCondition === "ARITHMETIC_OVERFLOW")
      val eAdd = intercept[SparkArithmeticException] {
        evalMergedPartial(mb, Seq(cntIn, multIn), Seq(Long.MaxValue), Seq(1L, 1L))
      }
      assert(eAdd.getCondition === "ARITHMETIC_OVERFLOW")
    }
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      val mb = mergePartial(Count(Literal(1)), Seq(cntIn), Seq(multIn))
      assert(evalMergedPartial(
        mb, Seq(cntIn, multIn), Seq(0L), Seq(4000000000L, 4000000000L)) ===
        Seq(4000000000L * 4000000000L))
      assert(evalMergedPartial(
        mb, Seq(cntIn, multIn), Seq(Long.MaxValue), Seq(1L, 1L)) ===
        Seq(Long.MinValue))
    }

    // 3. Unified N-semimodule single-row lift via mergeScaled(None, ...), bitwise pushability,
    //    scaleCount(1L, m) simplification, and tag preservation.
    val longCol = AttributeReference("lv", LongType, nullable = true)()
    val doubleCol = AttributeReference("dv", DoubleType, nullable = true)()
    val disSingle = pushable(Sum(longCol, NumericEvalContext(EvalMode.ANSI)))
      .mergeScaled(None, Seq(multIn)).asInstanceOf[MergeBuffer]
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

    // Count(1) with 1 mult uses the mult directly as a Count partial buffer (`merge_count(m)`).
    val cntSingle = pushable(Count(Literal(1)))
      .mergeScaled(None, Seq(multIn)).asInstanceOf[MergeBuffer]
    assert(!cntSingle.fromSingleRow && cntSingle.mults.isEmpty &&
      cntSingle.bufferInputs == Seq(multIn))
    assert(cntSingle.toString === s"merge_count($multIn)")
    assert(!cntSingle.updateExpressions.head.exists(_.isInstanceOf[Multiply]))
    assert(evalMergedPartial(cntSingle, Seq(multIn), Seq(10L), Seq(5L)) === Seq(15L))

    assert(pushable(Sum(longCol, NumericEvalContext(EvalMode.LEGACY)))
      .mergeScaled(None, Seq(multIn)).isInstanceOf[MergeBuffer])
    assert(pushable(Sum(doubleCol, NumericEvalContext(EvalMode.ANSI)))
      .mergeScaled(None, Seq(multIn)).isInstanceOf[MergeBuffer])
    assert(!pushable(BitAndAgg(longCol)).needsMultiplicity)
    assert(!pushable(BitOrAgg(longCol)).needsMultiplicity)
    assert(SplittableAggregate.unapply(
      AggregateExpression(BitXorAgg(longCol), Complete, isDistinct = false)).isEmpty)

    val taggedCount = Count(Literal(1))
    taggedCount.setTagValue(FunctionRegistry.FUNC_ALIAS, "my_cnt")
    val mbTagged = mergePartial(taggedCount, Seq(cntIn), Seq(multIn))
    val scaledMul = mbTagged.updateExpressions.head.collectFirst { case m: Multiply => m }.get
    assert(scaledMul.getTagValue(FunctionRegistry.FUNC_ALIAS) === Some("my_cnt"))
  }
}
