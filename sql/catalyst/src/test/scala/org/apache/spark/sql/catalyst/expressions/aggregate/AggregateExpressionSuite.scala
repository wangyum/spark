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
import org.apache.spark.sql.catalyst.analysis.{FunctionRegistry, TypeCheckResult, UnresolvedAttribute}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.{Add, AttributeReference, AttributeSet, BindReferences, Cast, EvalMode, ExpressionEvalHelper, Literal, NumericEvalContext}
import org.apache.spark.sql.catalyst.util.TypeUtils.ordinalNumber
import org.apache.spark.sql.types.{BooleanType, DayTimeIntervalType, Decimal, DecimalType, IntegerType, LongType, YearMonthIntervalType}

class AggregateExpressionSuite extends SparkFunSuite with ExpressionEvalHelper {

  test("test references from unresolved aggregate functions") {
    val x = UnresolvedAttribute("x")
    val y = UnresolvedAttribute("y")
    val actual = Sum(Add(x, y)).toAggregateExpression().references
    val expected = AttributeSet(x :: y :: Nil)
    assert(expected == actual, s"Expected: $expected. Actual: $actual")
  }

  test("test regr_r2 input types") {
    assert(RegrR2(Literal("a"), Literal(1d)).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> "\"DOUBLE\"",
          "inputSql" -> "\"a\"",
          "inputType" -> "\"STRING\""
        )
      )
    )
    assert(RegrR2(Literal(3.0D), Literal('b')).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(1),
          "requiredType" -> "\"DOUBLE\"",
          "inputSql" -> "\"b\"",
          "inputType" -> "\"STRING\""
        )
      )
    )
    assert(RegrR2(Literal(3.0D), Literal(Array(0))).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(1),
          "requiredType" -> "\"DOUBLE\"",
          "inputSql" -> "\"ARRAY(0)\"",
          "inputType" -> "\"ARRAY<INT>\""
        )
      )
    )
    assert(RegrR2(Literal(3.0D), Literal(1d)).checkInputDataTypes() ===
      TypeCheckResult.TypeCheckSuccess)
  }

  test("test regr_slope input types") {
    assert(RegrSlope(Literal("a"), Literal(1)).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> "\"DOUBLE\"",
          "inputSql" -> "\"a\"",
          "inputType" -> "\"STRING\""
        )
      )
    )
    assert(RegrSlope(Literal(3.0D), Literal('b')).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(1),
          "requiredType" -> "\"DOUBLE\"",
          "inputSql" -> "\"b\"",
          "inputType" -> "\"STRING\""
        )
      )
    )
    assert(RegrSlope(Literal(3.0D), Literal(Array(0))).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(1),
          "requiredType" -> "\"DOUBLE\"",
          "inputSql" -> "\"ARRAY(0)\"",
          "inputType" -> "\"ARRAY<INT>\""
        )
      )
    )
    assert(RegrSlope(Literal(3.0D), Literal(1D)).checkInputDataTypes() ===
      TypeCheckResult.TypeCheckSuccess)
  }

  test("test regr_intercept input types") {
    assert(RegrIntercept(Literal("a"), Literal(1)).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> "\"DOUBLE\"",
          "inputSql" -> "\"a\"",
          "inputType" -> "\"STRING\""
        )
      )
    )
    assert(RegrIntercept(Literal(3.0D), Literal('b')).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(1),
          "requiredType" -> "\"DOUBLE\"",
          "inputSql" -> "\"b\"",
          "inputType" -> "\"STRING\""
        )
      )
    )
    assert(RegrIntercept(Literal(3.0D), Literal(Array(0))).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(1),
          "requiredType" -> "\"DOUBLE\"",
          "inputSql" -> "\"ARRAY(0)\"",
          "inputType" -> "\"ARRAY<INT>\""
        )
      )
    )
    assert(RegrIntercept(Literal(3.0D), Literal(1D)).checkInputDataTypes() ===
      TypeCheckResult.TypeCheckSuccess)
  }

  test("SPARK-38506: DeferredIntegralSum add128, scale128, signedMultiplyHigh boundaries") {
    def unsignedLong(x: Long): BigInt = if (x >= 0) BigInt(x) else (BigInt(1) << 64) + BigInt(x)
    def signed128(lo: Long, hi: Long): BigInt = (BigInt(hi) << 64) + unsignedLong(lo)
    val min128 = -(BigInt(1) << 127)
    val max128 = (BigInt(1) << 127) - 1

    // 1. DeferredIntegralSum.scale128 on boundary, overflow, and null inputs (eval and codegen).
    val scaleCases = Seq(
      (0L, 0L, 1L),
      (-1L, 0L, 2L),
      (-1L, -1L, 2L),
      (-1L, -1L, Long.MaxValue),
      (0L, -1L, Long.MaxValue),
      (0L, 1L, Long.MaxValue),
      (Long.MinValue, 0L, 2L),
      (Long.MinValue, -1L, 2L),
      (Long.MaxValue, 0L, Long.MaxValue),
      (0x123456789ABCDEF0L, 0L, 0x0FEDCBA987654321L),
      (0L, Long.MinValue / 2, 2L),
      (1L, Long.MinValue / 2, 2L),
      (0L, Long.MinValue, 1L),
      (-1L, -2L, (1L << 62) + 1L)
    )
    scaleCases.foreach { case (lo, hi, m) =>
      val expected = signed128(lo, hi) * BigInt(m)
      assert(expected >= min128 && expected <= max128)
      val Seq(prodLo, prodHi) =
        DeferredIntegralSum.scale128(Literal(lo), Literal(hi), Literal(m))
      checkEvaluation(prodLo, expected.toLong)
      checkEvaluation(prodHi, (expected >> 64).toLong)
    }
    Seq(
      (0L, Long.MaxValue, 2L),
      (0L, Long.MinValue, 2L),
      (-1L, 1L, Long.MaxValue),
      (-1L, Long.MinValue / 2 - 1L, 2L)
    ).foreach { case (lo, hi, m) =>
      val Seq(_, prodHi) =
        DeferredIntegralSum.scale128(Literal(lo), Literal(hi), Literal(m))
      checkEvaluation(prodHi, null)
    }
    // Empty group `(null, 0L) * m` must stay `(null, 0L)` (not `(null, null)`).
    val Seq(emptyScaleLo, emptyScaleHi) = DeferredIntegralSum.scale128(
      Literal.create(null, LongType), Literal(0L), Literal(5L))
    checkEvaluation(emptyScaleLo, null)
    checkEvaluation(emptyScaleHi, 0L)
    // Overflowed group `(1L, null) * m` stays overflowed (`hi = null`).
    val Seq(_, nullScaleHi) = DeferredIntegralSum.scale128(
      Literal(1L), Literal.create(null, LongType), Literal(2L))
    checkEvaluation(nullScaleHi, null)

    // 2. DeferredIntegralSum.add128 on boundary, carry, overflow, and null inputs.
    val addCases = Seq(
      (1L, Long.MinValue, -1L, -1L),
      (-2L, Long.MaxValue, 1L, 0L),
      (1L, 0L, -1L, Long.MinValue),
      (-1L, Long.MaxValue, 1L, Long.MinValue),
      (-1L, -1L, 1L, -1L)
    )
    addCases.foreach { case (l1, h1, l2, h2) =>
      val expected = signed128(l1, h1) + signed128(l2, h2)
      assert(expected >= min128 && expected <= max128)
      val (sumLo, sumHi) =
        DeferredIntegralSum.add128(Literal(l1), Literal(h1), Literal(l2), Literal(h2))
      checkEvaluation(sumLo, expected.toLong)
      checkEvaluation(sumHi, (expected >> 64).toLong)
    }
    Seq(
      (-1L, Long.MaxValue, 1L, 0L),
      (0L, Long.MaxValue, 0L, Long.MaxValue),
      (0L, Long.MinValue, -1L, -1L),
      (0L, Long.MinValue, 0L, Long.MinValue)
    ).foreach { case (l1, h1, l2, h2) =>
      val (_, sumHi) =
        DeferredIntegralSum.add128(Literal(l1), Literal(h1), Literal(l2), Literal(h2))
      checkEvaluation(sumHi, null)
    }
    checkEvaluation(
      DeferredIntegralSum.add128(
        Literal(1L), Literal.create(null, LongType), Literal(1L), Literal(0L))._2, null)
    checkEvaluation(
      DeferredIntegralSum.add128(
        Literal(1L), Literal(0L), Literal(1L), Literal.create(null, LongType))._2, null)

    // 3. Identity: scale128High(v, v >> 63, m) equals Math.multiplyHigh(v, m) on boundaries,
    //    and returns null (without throwing) on 128-bit overflow or non-positive multiplicities.
    Seq(
      (0L, 1L),
      (-1L, 2L),
      (Long.MinValue, 2L),
      (Long.MinValue, Long.MaxValue),
      (Long.MaxValue, Long.MaxValue)
    ).foreach { case (v, m) =>
      val expected = BigInt(v) * BigInt(m)
      assert(DeferredIntegralSum.scale128High(v, v >> 63, m) ===
        java.lang.Long.valueOf((expected >> 64).toLong))
      assert(DeferredIntegralSum.scale128High(v, v >> 63, m) ===
        java.lang.Long.valueOf(Math.multiplyHigh(v, m)))
    }
    // Exact signed 128-bit scaling boundaries: -2^127 * 1 and (-2 * 2^64) * 2^62 fit;
    // -2^127 * 2, (+2 * 2^64) * 2^62, and (-2 * 2^64) * (2^62 + 1) overflow to null.
    assert(DeferredIntegralSum.scale128High(0L, Long.MinValue, 1L) ===
      java.lang.Long.valueOf(Long.MinValue))
    assert(DeferredIntegralSum.scale128High(0L, -2L, 1L << 62) ===
      java.lang.Long.valueOf(Long.MinValue))
    assert(DeferredIntegralSum.scale128High(-1L, Long.MaxValue, 1L) ===
      java.lang.Long.valueOf(Long.MaxValue))
    assert(DeferredIntegralSum.scale128High(0L, Long.MinValue, 2L) == null)
    assert(DeferredIntegralSum.scale128High(0L, 2L, 1L << 62) == null)
    assert(DeferredIntegralSum.scale128High(0L, -2L, (1L << 62) + 1L) == null)

    // 4. Per-row add/merge hot path is pure inline branchless Catalyst bitwise arithmetic:
    //    no TryEval and no StaticInvoke in updateExpressions/mergeExpressions, and no TryEval in
    //    scale128.
    val disHot = DeferredIntegralSum(
      AttributeReference("v", LongType, nullable = true)(), NumericEvalContext(EvalMode.ANSI))
    assert(!disHot.updateExpressions.exists(_.exists {
      case _: org.apache.spark.sql.catalyst.expressions.TryEval |
           _: org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke => true
      case _ => false
    }))
    assert(!disHot.mergeExpressions.exists(_.exists {
      case _: org.apache.spark.sql.catalyst.expressions.TryEval |
           _: org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke => true
      case _ => false
    }))
    val Seq(_, scaledHiExpr) = DeferredIntegralSum.scale128(Literal(1L), Literal(0L), Literal(2L))
    assert(!scaledHiExpr.exists(_.isInstanceOf[org.apache.spark.sql.catalyst.expressions.TryEval]))
  }

  test("SPARK-38506: DeferredIntegralSum 128-bit overflow latching and LEGACY guard") {
    intercept[IllegalArgumentException] {
      DeferredIntegralSum(Literal(1L), NumericEvalContext(EvalMode.LEGACY))
    }

    val loIn = AttributeReference("lo", LongType, nullable = true)()
    val hiIn = AttributeReference("hi", LongType, nullable = true)()

    Seq(EvalMode.ANSI, EvalMode.TRY).foreach { mode =>
      val dis = DeferredIntegralSum(
        Literal.create(null, LongType), NumericEvalContext(mode))
      val mb = MergeBuffer.of(dis, Seq(loIn, hiIn))
      val mergeBound = mb.mergeExpressions.map(
        BindReferences.bindReference(_, mb.aggBufferAttributes ++ mb.inputAggBufferAttributes))
      val evalBound = BindReferences.bindReference(mb.evaluateExpression, mb.aggBufferAttributes)

      // 1. add128 128-bit positive overflow: (hi=Long.MaxValue, lo=-1) + (hi=0, lo=1) -> hi=null,
      //    and hi=null must stay latched even after merging a cancelling negative value.
      val ovfAdd = mergeBound.map(_.eval(InternalRow(-1L, Long.MaxValue, 1L, 0L)))
      assert(ovfAdd(0) != null && ovfAdd(1) == null)
      val afterCancel = mergeBound.map(_.eval(
        InternalRow(ovfAdd(0), ovfAdd(1), 0L, Long.MinValue)))
      assert(afterCancel(0) != null && afterCancel(1) == null)

      // 2. Empty group `(null, 0L)` merges cleanly as identity with empty, normal, and overflow.
      assert(mergeBound.map(_.eval(InternalRow(null, 0L, null, 0L))) === Seq(null, 0L))
      assert(evalBound.eval(InternalRow(null, 0L)) === null)
      assert(mergeBound.map(_.eval(InternalRow(null, 0L, 42L, 0L))) === Seq(42L, 0L))
      assert(mergeBound.map(_.eval(InternalRow(42L, 0L, null, 0L))) === Seq(42L, 0L))
      assert(mergeBound.map(_.eval(InternalRow(null, 0L, 1L, null))) === Seq(1L, null))

      // 3. Signed high-word boundary: (hi1 = Long.MinValue, lo1 = 1) + (hi2 = -1, lo2 = -1)
      //    equals -2^127.
      assert(mergeBound.map(_.eval(InternalRow(1L, Long.MinValue, -1L, -1L))) ===
        Seq(0L, Long.MinValue))

      if (mode == EvalMode.ANSI) {
        val err = intercept[SparkArithmeticException] {
          evalBound.eval(InternalRow.fromSeq(afterCancel))
        }
        assert(err.getCondition === "ARITHMETIC_OVERFLOW")
      } else {
        assert(evalBound.eval(InternalRow.fromSeq(afterCancel)) === null)
      }
    }
  }

  test("SPARK-38506: MergeBuffer type checks, resolved, canonicalized & formatting") {
    val decType = DecimalType(10, 2)
    val decSumType = DecimalType(20, 2)
    val sumDec = Sum(Literal(Decimal(1, 10, 2)), NumericEvalContext(EvalMode.ANSI))
    val avgDec = Average(Literal(Decimal(1, 10, 2)), EvalMode.ANSI)
    val dis = DeferredIntegralSum(Literal(1L), NumericEvalContext(EvalMode.ANSI))

    // 1. checkInputDataTypes failures: non-MergeBuffer-backed aggregates (Count, Min, non-Decimal
    //    Sum/Average, interval Sum/Average), wrong buffer type/arity, and non-Long/nullable mults.
    assert(MergeBuffer(Count(Literal(1)), Seq(Literal(1L))).checkInputDataTypes().isFailure)
    assert(MergeBuffer(Min(Literal(1L)), Seq(Literal(1L))).checkInputDataTypes().isFailure)
    val sumTryLong = Sum(Literal(1L), NumericEvalContext(EvalMode.TRY))
    val sumAnsiLong = Sum(Literal(1L), NumericEvalContext(EvalMode.ANSI))
    val sumLegacyLong = Sum(Literal(1L), NumericEvalContext(EvalMode.LEGACY))
    val sumDouble = Sum(Literal(1.0), NumericEvalContext(EvalMode.ANSI))
    val avgDouble = Average(Literal(1.0), EvalMode.ANSI)
    val sumYm = Sum(Literal.create(1, YearMonthIntervalType()))
    val avgDt = Average(Literal.create(1L, DayTimeIntervalType()))
    assert(MergeBuffer(sumTryLong, Seq(Literal(1L), Literal(false)), Seq(Literal(2L)))
      .checkInputDataTypes().isFailure)
    assert(MergeBuffer(sumAnsiLong, Seq(Literal(1L)), Seq(Literal(2L)))
      .checkInputDataTypes().isFailure)
    assert(MergeBuffer(sumLegacyLong, Seq(Literal(1L))).checkInputDataTypes().isFailure)
    assert(MergeBuffer(sumDouble, Seq(Literal(1.0))).checkInputDataTypes().isFailure)
    assert(MergeBuffer(avgDouble, Seq(Literal(1.0), Literal(1L))).checkInputDataTypes().isFailure)
    assert(MergeBuffer(sumYm, Seq(Literal.create(1, YearMonthIntervalType())), Seq(Literal(2L)))
      .checkInputDataTypes().isFailure)
    assert(MergeBuffer(avgDt, Seq(Literal.create(1L, DayTimeIntervalType()), Literal(1L)),
      Seq(Literal(2L))).checkInputDataTypes().isFailure)
    // Wrong buffer arity / type and invalid/nullable multiplicities on MergeBuffer-backed aggs.
    assert(MergeBuffer(dis, Seq(Literal(1L))).checkInputDataTypes().isFailure)
    assert(MergeBuffer(dis, Seq(Literal(1), Literal(0L))).checkInputDataTypes().isFailure)
    assert(MergeBuffer(dis, Seq(Literal(1L), Literal(0L)), Seq(Literal(1)))
      .checkInputDataTypes().isFailure)
    val nullableMult = AttributeReference("m_null", LongType, nullable = true)()
    assert(MergeBuffer(dis, Seq(Literal(1L), Literal(0L)), Seq(nullableMult))
      .checkInputDataTypes().isFailure)
    assert(MergeBuffer(dis, Seq(Literal(1L), Literal(0L)), Seq(Literal.create(null, LongType)))
      .checkInputDataTypes().isFailure)
    // Sum/Average scaleBuffer & liftSingleRow reject non-Decimal instances directly.
    Seq(sumTryLong, sumAnsiLong, sumLegacyLong, sumDouble, sumYm).foreach { badSum =>
      intercept[IllegalArgumentException](badSum.scaleBuffer(Seq(Literal(1L)), Literal(2L)))
      intercept[IllegalArgumentException](badSum.liftSingleRow)
    }
    Seq(avgDouble, avgDt).foreach { badAvg =>
      intercept[IllegalArgumentException](
        badAvg.scaleBuffer(Seq(Literal(1.0), Literal(1L)), Literal(2L)))
      intercept[IllegalArgumentException](badAvg.liftSingleRow)
    }
    // DeferredIntegralSum.scale128High rejects non-positive multiplicities (m <= 0) by returning
    // null directly (latching 128-bit overflow without exceptions or TryEval).
    Seq(0L, -1L, Long.MinValue).foreach { badM =>
      assert(DeferredIntegralSum.scale128High(1L, 0L, badM) == null)
      val Seq(_, prodHi) = DeferredIntegralSum.scale128(Literal(1L), Literal(0L), Literal(badM))
      checkEvaluation(prodHi, null)
    }
    // Valid MergeBuffer-backed aggregates pass checkInputDataTypes.
    assert(MergeBuffer(dis, Seq(Literal(1L), Literal(0L))).checkInputDataTypes().isSuccess)
    assert(MergeBuffer(dis, Seq(Literal(1L), Literal(0L)), Seq(Literal(2L)))
      .checkInputDataTypes().isSuccess)
    assert(MergeBuffer(sumDec, Seq(Literal(Decimal(1, 20, 2)), Literal(false)), Seq(Literal(2L)))
      .checkInputDataTypes().isSuccess)
    assert(MergeBuffer(avgDec, Seq(Literal(Decimal(1, 20, 2)), Literal(1L)), Seq(Literal(2L)))
      .checkInputDataTypes().isSuccess)

    // 2. resolved, canonicalized, prettyName, and toString contracts.
    val unresolvedMb = MergeBuffer(Sum(UnresolvedAttribute("x")), Seq(Literal(1L)))
    assert(!unresolvedMb.resolved)

    val a1 = AttributeReference("a", decType)()
    val b2 = AttributeReference("b", decType)()
    val decBufRef = AttributeReference("buf", decSumType)()
    val emptyRef = AttributeReference("isEmpty", BooleanType, nullable = false)()
    val multRef = AttributeReference("m", LongType, nullable = false)()
    val mb1 = MergeBuffer(
      Sum(a1, NumericEvalContext(EvalMode.ANSI)), Seq(decBufRef, emptyRef), Seq(multRef))
    val mb2 = MergeBuffer(
      Sum(b2, NumericEvalContext(EvalMode.ANSI)), Seq(decBufRef, emptyRef), Seq(multRef))
    assert(mb1.semanticEquals(mb2))
    assert(mb1.toString.contains("mult=[m#"))

    // DeferredIntegralSum preserves FUNC_ALIAS (e.g. "try_sum"), and MergeBuffer.of strips
    // original children so references contain only bufferInputs ++ mults.
    val intA1 = AttributeReference("a", IntegerType)()
    val disDefault = DeferredIntegralSum(Literal(1L), NumericEvalContext(EvalMode.TRY))
    assert(disDefault.prettyName === "sum")
    val disTry = DeferredIntegralSum(intA1, NumericEvalContext(EvalMode.TRY))
    disTry.setTagValue(FunctionRegistry.FUNC_ALIAS, "try_sum")
    assert(disTry.prettyName === "try_sum")
    val loRef = AttributeReference("lo", LongType, nullable = true)()
    val hiRef = AttributeReference("hi", LongType, nullable = true)()
    val mbTry = MergeBuffer.of(disTry, Seq(loRef, hiRef))
    assert(mbTry.toString.startsWith("merge_try_sum("))
    assert(mbTry.references === AttributeSet(Seq(loRef, hiRef)))

    // No redundant Long -> Long Cast in DeferredIntegralSum.updateExpressions.
    val longCol = AttributeReference("lv", LongType, nullable = true)()
    val disLong = DeferredIntegralSum(longCol, NumericEvalContext(EvalMode.ANSI))
    assert(!disLong.updateExpressions.exists(_.exists(_.isInstanceOf[Cast])))
  }
}
