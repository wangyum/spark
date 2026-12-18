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
import org.apache.spark.sql.catalyst.expressions.{Add, AttributeReference, AttributeSet, BindReferences, Cast, EvalMode, ExpressionEvalHelper, If, Literal, Multiply, NumericEvalContext}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.util.TypeUtils.ordinalNumber
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BooleanType, Decimal, DecimalType, IntegerType, LongType}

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
      val Seq(prodLo, prodHi, prodEmpty) =
        DeferredIntegralSum.scale128(Literal(lo), Literal(hi), Literal(false), Literal(m))
      checkEvaluation(prodLo, expected.toLong)
      checkEvaluation(prodHi, (expected >> 64).toLong)
      checkEvaluation(prodEmpty, false)
    }
    Seq(
      (0L, Long.MaxValue, 2L),
      (0L, Long.MinValue, 2L),
      (-1L, 1L, Long.MaxValue),
      (-1L, Long.MinValue / 2 - 1L, 2L)
    ).foreach { case (lo, hi, m) =>
      val Seq(_, prodHi, _) =
        DeferredIntegralSum.scale128(Literal(lo), Literal(hi), Literal(false), Literal(m))
      checkEvaluation(prodHi, null)
    }
    val Seq(_, nullScaleHi, _) = DeferredIntegralSum.scale128(
      Literal(1L), Literal.create(null, LongType), Literal(false), Literal(2L))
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

    // 3. DeferredIntegralSum.signedMultiplyHigh on boundary and null inputs.
    Seq(
      (0L, 1L),
      (-1L, 2L),
      (Long.MinValue, 2L),
      (Long.MinValue, Long.MaxValue),
      (Long.MaxValue, Long.MaxValue)
    ).foreach { case (v, m) =>
      val expected = BigInt(v) * BigInt(m)
      checkEvaluation(
        DeferredIntegralSum.signedMultiplyHigh(Literal(v), Literal(m)), (expected >> 64).toLong)
    }
    checkEvaluation(
      DeferredIntegralSum.signedMultiplyHigh(Literal.create(null, LongType), Literal(1L)), null)
    checkEvaluation(
      DeferredIntegralSum.signedMultiplyHigh(Literal(1L), Literal.create(null, LongType)), null)
  }

  test("SPARK-38506: MergeBuffer try_avg(DECIMAL) count scaling never produces null NPE") {
    val decType = DecimalType(20, 2)
    val sumType = DecimalType(30, 2)
    val sumIn = AttributeReference("sum", sumType, nullable = true)()
    val countIn = AttributeReference("count", LongType, nullable = false)()
    val multIn = AttributeReference("m", LongType, nullable = false)()
    val overflowRow = InternalRow(
      Decimal(0L, 30, 2), 0L, Decimal(0L, 30, 2), 4000000000L, 4000000000L)
    val addOverflowRow = InternalRow(
      Decimal(0L, 30, 2), Long.MaxValue, Decimal(0L, 30, 2), 1L, 1L)

    // ANSI count scaling and add throw ARITHMETIC_OVERFLOW rather than NPE in DecimalDivide.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
      val tryAvg = Average(Literal.create(null, decType), EvalMode.TRY)
      val mbAnsi = MergeBuffer(tryAvg, Seq(sumIn, countIn), Some(multIn))
      val ansiInputs = mbAnsi.aggBufferAttributes ++ Seq(sumIn, countIn, multIn)
      val ansiUpdate = mbAnsi.updateExpressions.map(BindReferences.bindReference(_, ansiInputs))
      val eMul = intercept[SparkArithmeticException] {
        ansiUpdate.foreach(_.eval(overflowRow))
      }
      assert(eMul.getCondition === "ARITHMETIC_OVERFLOW")
      val eAdd = intercept[SparkArithmeticException] {
        ansiUpdate.foreach(_.eval(addOverflowRow))
      }
      assert(eAdd.getCondition === "ARITHMETIC_OVERFLOW")
    }

    // LEGACY count scaling and add wrap without nulling count or throwing NPE on evaluate.
    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      val tryAvg = Average(Literal.create(null, decType), EvalMode.TRY)
      val mbLegacy = MergeBuffer(tryAvg, Seq(sumIn, countIn), Some(multIn))
      val legacyInputs = mbLegacy.aggBufferAttributes ++ Seq(sumIn, countIn, multIn)
      val legacyUpdate =
        mbLegacy.updateExpressions.map(BindReferences.bindReference(_, legacyInputs))
      val legacyEval = BindReferences.bindReference(
        mbLegacy.evaluateExpression, mbLegacy.aggBufferAttributes)
      val updatedMulBuf = legacyUpdate.map(_.eval(overflowRow))
      assert(legacyEval.eval(InternalRow.fromSeq(updatedMulBuf)) === Decimal(0L, 24, 6))
      val updatedAddBuf = legacyUpdate.map(_.eval(addOverflowRow))
      assert(updatedAddBuf(1) === Long.MinValue)
      assert(legacyEval.eval(InternalRow.fromSeq(updatedAddBuf)) === Decimal(0L, 24, 6))
    }
  }

  test("SPARK-38506: DeferredIntegralSum 128-bit overflow latching and LEGACY guard") {
    intercept[IllegalArgumentException] {
      DeferredIntegralSum(Literal(1L), NumericEvalContext(EvalMode.LEGACY))
    }

    val loIn = AttributeReference("lo", LongType, nullable = false)()
    val hiIn = AttributeReference("hi", LongType, nullable = true)()
    val emptyIn = AttributeReference("isEmpty", BooleanType, nullable = false)()
    val multIn = AttributeReference("m", LongType, nullable = false)()

    Seq(EvalMode.ANSI, EvalMode.TRY).foreach { mode =>
      val dis = DeferredIntegralSum(
        Literal.create(null, LongType), NumericEvalContext(mode))
      val mb = MergeBuffer(dis, Seq(loIn, hiIn, emptyIn), Some(multIn))
      val allInputs = mb.aggBufferAttributes ++ Seq(loIn, hiIn, emptyIn, multIn)
      val updateBound = mb.updateExpressions.map(BindReferences.bindReference(_, allInputs))
      val mergeBound = mb.mergeExpressions.map(
        BindReferences.bindReference(_, mb.aggBufferAttributes ++ mb.inputAggBufferAttributes))
      val evalBound = BindReferences.bindReference(mb.evaluateExpression, mb.aggBufferAttributes)

      // 1. add128 128-bit positive overflow: (hi=Long.MaxValue, lo=-1) + (hi=0, lo=1) -> hi=null,
      //    and hi=null must stay latched even after merging a cancelling negative value.
      val ovfAdd = mergeBound.map(_.eval(InternalRow(-1L, Long.MaxValue, false, 1L, 0L, false)))
      assert(ovfAdd(1) === null && ovfAdd(2) === false)
      val afterCancel = mergeBound.map(_.eval(
        InternalRow(ovfAdd(0), ovfAdd(1), ovfAdd(2), 0L, Long.MinValue, false)))
      assert(afterCancel(1) === null && afterCancel(2) === false)

      // 2. scale128 128-bit overflow for both positive and negative high words -> hi=null.
      val ovfScalePos = updateBound.map(
        _.eval(InternalRow(0L, 0L, true, 0L, Long.MaxValue, false, 2L)))
      assert(ovfScalePos(1) === null && ovfScalePos(2) === false)
      val ovfScaleNeg = updateBound.map(
        _.eval(InternalRow(0L, 0L, true, 0L, Long.MinValue, false, 2L)))
      assert(ovfScaleNeg(1) === null && ovfScaleNeg(2) === false)

      // 3. Signed high-word boundaries:
      //    - scale128: hiBuf = -2, loBuf = -1 (V = -2^64 - 1), m = 2^62 + 1 must not underflow
      //      `hiBuf * m` and must cancel with +(2^64 + 1) * (2^62 + 1) back to 0L.
      //    - add128: (hi1 = Long.MinValue, lo1 = 1) + (hi2 = -1, lo2 = -1) -> -2^127.
      val boundaryM = (1L << 62) + 1L
      val afterNeg = updateBound.map(_.eval(InternalRow(0L, 0L, true, -1L, -2L, false, boundaryM)))
      assert(afterNeg === Seq(-boundaryM, -boundaryM - 1L, false))
      val afterCancelBoundary = updateBound.map(_.eval(
        InternalRow(afterNeg(0), afterNeg(1), afterNeg(2), 1L, 1L, false, boundaryM)))
      assert(afterCancelBoundary === Seq(0L, 0L, false))
      assert(evalBound.eval(InternalRow.fromSeq(afterCancelBoundary)) === 0L)
      assert(mergeBound.map(_.eval(InternalRow(1L, Long.MinValue, false, -1L, -1L, false))) ===
        Seq(0L, Long.MinValue, false))

      Seq(afterCancel, ovfScalePos, ovfScaleNeg).foreach { buf =>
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
  }

  test("SPARK-38506: MergeBuffer scaleDecimal p<38 overflow, Count overflow, resolved & canon") {
    // 1. scaleDecimal else-branch (targetType.precision < 38): DECIMAL(10, 2) -> DECIMAL(20, 2).
    //    sum * m fits in DECIMAL(38, 2) but overflows DECIMAL(20, 2); updateExpressions must
    //    latch null (not throw early), and evaluateExpression throws only in ANSI mode.
    val dec10 = DecimalType(10, 2)
    val sum20 = DecimalType(20, 2)
    val sumIn = AttributeReference("sum", sum20, nullable = true)()
    val emptyIn = AttributeReference("isEmpty", BooleanType, nullable = false)()
    val multIn = AttributeReference("m", LongType, nullable = false)()
    val bigSum20 = Decimal(BigDecimal("999999999999999999.00"), 20, 2)

    Seq(EvalMode.ANSI, EvalMode.TRY, EvalMode.LEGACY).foreach { mode =>
      val sumFn = Sum(Literal.create(null, dec10), NumericEvalContext(mode))
      val mb = MergeBuffer(sumFn, Seq(sumIn, emptyIn), Some(multIn))
      val updateBound = mb.updateExpressions.map(
        BindReferences.bindReference(_, mb.aggBufferAttributes ++ Seq(sumIn, emptyIn, multIn)))
      val evalBound = BindReferences.bindReference(mb.evaluateExpression, mb.aggBufferAttributes)

      val updated = updateBound.map(
        _.eval(InternalRow(Decimal(0L, 20, 2), true, bigSum20, false, 10L)))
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
      val cntAnsi = MergeBuffer(Count(Literal(1)), Seq(cntIn), Some(multIn))
      val cntAnsiUpdate = cntAnsi.updateExpressions.map(
        BindReferences.bindReference(_, cntAnsi.aggBufferAttributes ++ Seq(cntIn, multIn)))
      val eMul = intercept[SparkArithmeticException] {
        cntAnsiUpdate.foreach(_.eval(InternalRow(0L, 4000000000L, 4000000000L)))
      }
      assert(eMul.getCondition === "ARITHMETIC_OVERFLOW")
      val eAdd = intercept[SparkArithmeticException] {
        cntAnsiUpdate.foreach(_.eval(InternalRow(Long.MaxValue, 1L, 1L)))
      }
      assert(eAdd.getCondition === "ARITHMETIC_OVERFLOW")
    }

    withSQLConf(SQLConf.ANSI_ENABLED.key -> "false") {
      val cntLegacy = MergeBuffer(Count(Literal(1)), Seq(cntIn), Some(multIn))
      val cntLegacyUpdate = cntLegacy.updateExpressions.map(
        BindReferences.bindReference(_, cntLegacy.aggBufferAttributes ++ Seq(cntIn, multIn)))
      assert(cntLegacyUpdate.map(_.eval(InternalRow(0L, 4000000000L, 4000000000L))) ===
        Seq(4000000000L * 4000000000L))
      assert(cntLegacyUpdate.map(_.eval(InternalRow(Long.MaxValue, 1L, 1L))) ===
        Seq(Long.MinValue))
    }

    // 3. checkInputDataTypes failures: buffer mismatch, non-Long multiplicity, unsupported func.
    assert(MergeBuffer(Count(Literal(1)), Seq(Literal(1))).checkInputDataTypes().isFailure)
    assert(MergeBuffer(Count(Literal(1)), Seq(Literal(1L)), Some(Literal(1)))
      .checkInputDataTypes().isFailure)
    val minMultCheck = MergeBuffer(Min(Literal(1)), Seq(Literal(1)), Some(Literal(1L)))
      .checkInputDataTypes()
    assert(minMultCheck.isFailure)
    assert(minMultCheck.asInstanceOf[TypeCheckResult.TypeCheckFailure].message
      .contains("does not support multiplicity scaling"))
    val ansiLongSumCheck = MergeBuffer(
      Sum(Literal(1L), NumericEvalContext(EvalMode.ANSI)), Seq(Literal(1L)), Some(Literal(1L)))
      .checkInputDataTypes()
    assert(ansiLongSumCheck.isFailure)

    // 4. resolved, canonicalized, prettyName, and toString contracts.
    val unresolvedMb = MergeBuffer(Sum(UnresolvedAttribute("x")), Seq(Literal(1L)))
    assert(!unresolvedMb.resolved)

    val a1 = AttributeReference("a", IntegerType)()
    val b2 = AttributeReference("b", IntegerType)()
    val bufRef = AttributeReference("buf", LongType)()
    val mb1 = MergeBuffer(
      Sum(a1, NumericEvalContext(EvalMode.LEGACY, allowDecimalPrecisionLoss = true)),
      Seq(bufRef), None)
    val mb2 = MergeBuffer(
      Sum(b2, NumericEvalContext(EvalMode.LEGACY, allowDecimalPrecisionLoss = true)),
      Seq(bufRef), None)
    assert(mb1.semanticEquals(mb2))

    // DeferredIntegralSum preserves FUNC_ALIAS (e.g. "try_sum") and MergeBuffer.toString
    // preserves the "; mult=" separator for EXPLAIN FORMATTED Aggregate Attributes.
    val disDefault = DeferredIntegralSum(Literal(1L), NumericEvalContext(EvalMode.TRY))
    assert(disDefault.prettyName === "sum")
    val disTry = DeferredIntegralSum(Literal(1L), NumericEvalContext(EvalMode.TRY))
    disTry.setTagValue(FunctionRegistry.FUNC_ALIAS, "try_sum")
    assert(disTry.prettyName === "try_sum")
    val mbWithMult = MergeBuffer(
      disTry,
      Seq(
        AttributeReference("lo", LongType, nullable = false)(),
        AttributeReference("hi", LongType, nullable = true)(),
        AttributeReference("isEmpty", BooleanType, nullable = false)()),
      Some(multIn))
    assert(mbWithMult.toString.startsWith("merge_try_sum("))
    assert(mbWithMult.toString.contains("; mult="))
    assert(!mb1.toString.contains("; mult="))

    // 5. Compact updateExpressions (no exponential expansion), single-layer null guards in
    //    fromSingleRow, Count tag propagation, and no redundant Long -> Long Cast.
    val longCol = AttributeReference("lv", LongType, nullable = true)()
    val decCol = AttributeReference("dv", DecimalType(10, 2), nullable = true)()
    val disLong = DeferredIntegralSum(longCol, NumericEvalContext(EvalMode.ANSI))
    assert(!disLong.updateExpressions.exists(_.exists(_.isInstanceOf[Cast])))

    val disPartial = MergeBuffer.fromPartialBuffers(
      disLong,
      Seq(
        AttributeReference("lo", LongType, nullable = false)(),
        AttributeReference("hi", LongType, nullable = true)(),
        AttributeReference("isEmpty", BooleanType, nullable = false)()),
      Some(multIn))
    assert(disPartial.updateExpressions.map(_.collect {
      case s: StaticInvoke if s.functionName == "scale128HighExact" => 1
    }.sum).sum === 1)
    assert(disPartial.updateExpressions.map(_.collect { case _: Multiply => 1 }.sum).sum === 2)

    val disSingle = MergeBuffer.fromSingleRow(disLong, multIn)
    assert(disSingle.multiplicity.isEmpty)
    assert(!disSingle.updateExpressions.exists(_.exists {
      case s: StaticInvoke if s.functionName == "scale128HighExact" => true
      case _ => false
    }))
    assert(disSingle.updateExpressions.map(_.collect {
      case s: StaticInvoke if s.functionName == "multiplyHigh" => 1
    }.sum).sum === 1)

    val decSumSingle = MergeBuffer.fromSingleRow(
      Sum(decCol, NumericEvalContext(EvalMode.ANSI)), multIn)
    assert(decSumSingle.multiplicity.isEmpty)
    // Single-layer If(IsNull(dv), 0, scaleDecimal(...)) rather than nested If.
    assert(decSumSingle.updateExpressions.head.collect { case _: If => 1 }.size === 1)
    assert(decSumSingle.updateExpressions.head.collect { case _: Multiply => 1 }.size === 1)

    val decAvgSingle = MergeBuffer.fromSingleRow(Average(decCol, EvalMode.ANSI), multIn)
    assert(decAvgSingle.multiplicity.isEmpty)
    assert(decAvgSingle.updateExpressions(1).collect { case _: Multiply => 1 }.isEmpty)

    val taggedCount = Count(Literal(1))
    taggedCount.setTagValue(FunctionRegistry.FUNC_ALIAS, "my_cnt")
    val mbTaggedCount = MergeBuffer(taggedCount, Seq(cntIn), Some(multIn))
    val scaledMul =
      mbTaggedCount.updateExpressions.head.collectFirst { case m: Multiply => m }.get
    assert(scaledMul.getTagValue(FunctionRegistry.FUNC_ALIAS) === Some("my_cnt"))
  }
}
