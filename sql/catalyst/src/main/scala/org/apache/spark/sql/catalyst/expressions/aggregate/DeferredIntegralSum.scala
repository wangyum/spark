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

import org.apache.spark.QueryContext
import org.apache.spark.sql.catalyst.analysis.FunctionRegistry
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.{EvalMode, _}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, UnaryLike}
import org.apache.spark.sql.catalyst.util.UnsignedMath
import org.apache.spark.sql.types.{AbstractDataType, DataType, IntegralType, LongType}

/**
 * An internal 128-bit variant of ANSI/TRY integral [[Sum]] used when pushing a
 * [[org.apache.spark.sql.catalyst.plans.logical.PartialAggregate]] below a join.
 *
 * It accumulates exact signed 128-bit sums in two fixed-width primitive buffer columns
 * `(sumLo: Long, sumHi: Long)` representing `hi * 2^64 + unsigned(lo)` (range
 * `[-2^127, 2^127 - 1]`, 16 bytes in UnsafeRow / `FastHashMap`), encoding three states via null
 * bits without an `isEmpty` column:
 *  - empty group:      `(sumLo = null, sumHi = 0L)`
 *  - normal 128-bit:   `(sumLo != null, sumHi != null)`
 *  - 128-bit overflow: `(sumLo != null, sumHi = null)`
 *
 * Because 128-bit addition and multiplication by positive 64-bit join multiplicities are exact
 * across any grouping or merge order, intermediate partial sums or `sum * m` never trigger false
 * 64-bit overflows when positive and negative values cancel out, and unmatched rows dropped by
 * the join never throw. The 64-bit `Long` range check (`hi == (lo >> 63)`) runs once in
 * `evaluateExpression` after the join, throwing the exact ANSI `ARITHMETIC_OVERFLOW` error
 * (preserving `QueryContext`) or returning `null` in `TRY` mode.
 */
case class DeferredIntegralSum(
    child: Expression,
    evalContext: NumericEvalContext)
  extends DeclarativeAggregate
  with ExpectsInputTypes
  with UnaryLike[Expression]
  with SupportQueryContext
  with SplittableAggregate {

  require(
    evalContext.evalMode == EvalMode.ANSI || evalContext.evalMode == EvalMode.TRY,
    s"DeferredIntegralSum requires ANSI or TRY eval mode, got ${evalContext.evalMode}")

  override def prettyName: String =
    getTagValue(FunctionRegistry.FUNC_ALIAS).getOrElse("sum")

  override def nullable: Boolean = true

  override def dataType: DataType = LongType

  override def inputTypes: Seq[AbstractDataType] = Seq(IntegralType)

  // Null iff no non-null input has been accumulated (empty group).
  private lazy val lo = AttributeReference("sumLo", LongType, nullable = true)()

  // Null only on 128-bit overflow, when the sum is outside [-2^127, 2^127 - 1].
  private lazy val hi = AttributeReference("sumHi", LongType, nullable = true)()

  override lazy val aggBufferAttributes: Seq[AttributeReference] = lo :: hi :: Nil

  override lazy val initialValues: Seq[Expression] =
    Seq(Literal.create(null, LongType), Literal(0L, LongType))

  override lazy val updateExpressions: Seq[Expression] = {
    val base = if (child.nullable) KnownNotNull(child) else child
    val x = if (base.dataType == LongType) base else base.cast(LongType)
    val curLo = Coalesce(Seq(lo, Literal(0L, LongType)))
    val addedLo = Add(curLo, x, SplittableAggregate.legacyEvalContext)
    val xHi = ShiftRight(x, Literal(63))
    val addedHi = DeferredIntegralSum.add128High(curLo, hi, x, xHi, addedLo)
    if (child.nullable) {
      Seq(If(child.isNull, lo, addedLo), If(child.isNull, hi, addedHi))
    } else {
      Seq(addedLo, addedHi)
    }
  }

  override lazy val mergeExpressions: Seq[Expression] = {
    val (mergedLo, mergedHi) = DeferredIntegralSum.add128(lo.left, hi.left, lo.right, hi.right)
    Seq(mergedLo, mergedHi)
  }

  override lazy val evaluateExpression: Expression = {
    // Value fits in signed 64-bit Long iff hi is non-null and equals the sign extension of lo.
    val fitsInLong = hi.isNotNull && (hi === ShiftRight(lo, Literal(63)))
    val onOverflow = if (evalContext.evalMode == EvalMode.ANSI) {
      // Trigger the exact ANSI long-overflow error post-join only for surviving groups,
      // preserving this aggregate's QueryContext origin and tags.
      val err = CurrentOrigin.withOrigin(origin) {
        Add(Literal(Long.MaxValue), Literal(1L), evalContext)
      }
      err.copyTagsFrom(this)
      err
    } else {
      Literal.create(null, LongType)
    }
    If(lo.isNull, Literal.create(null, LongType), If(fitsInLong, lo, onOverflow))
  }

  override def needsMultiplicity: Boolean = true

  override def supportsMergeBuffer: Boolean = true

  override def scaleBuffer(bufferExprs: Seq[Expression], mult: Expression): Seq[Expression] = {
    val Seq(loBuf, hiBuf) = bufferExprs
    DeferredIntegralSum.scale128(loBuf, hiBuf, mult)
  }

  override def liftSingleRow: Seq[Expression] = {
    val x = if (child.dataType == LongType) child else child.cast(LongType)
    val hiExpr = if (child.nullable) {
      If(x.isNull, Literal(0L, LongType), ShiftRight(KnownNotNull(x), Literal(63)))
    } else {
      ShiftRight(x, Literal(63))
    }
    Seq(x, hiExpr)
  }

  override def flatArguments: Iterator[Any] = Iterator(child)

  override def initQueryContext(): Option[QueryContext] =
    if (evalContext.evalMode == EvalMode.ANSI) Some(origin.context) else None

  override protected def withNewChildInternal(newChild: Expression): Expression =
    copy(child = newChild)
}

object DeferredIntegralSum {

  /**
   * Branchless inline signed 128-bit high-word addition `(hi1 + hi2 + unsignedCarry(lo1, lo2))`
   * expressed with pure Catalyst bitwise operators (no `TryEval` or `StaticInvoke` in the per-row
   * loop). Returns `null` on signed 128-bit overflow and preserves an already-latched `null` high
   * word via SQL null propagation.
   */
  private[aggregate] def add128High(
      lo1: Expression,
      hi1: Expression,
      lo2: Expression,
      hi2: Expression,
      loSum: Expression): Expression = {
    val carry = ShiftRightUnsigned(
      BitwiseOr(
        BitwiseAnd(lo1, lo2),
        BitwiseAnd(BitwiseOr(lo1, lo2), BitwiseNot(loSum))),
      Literal(63))
    val hiSum = Add(
      Add(hi1, hi2, SplittableAggregate.legacyEvalContext),
      carry,
      SplittableAggregate.legacyEvalContext)
    val overflow = LessThan(
      BitwiseAnd(BitwiseXor(hi1, hiSum), BitwiseXor(hi2, hiSum)),
      Literal(0L))
    If(overflow, Literal.create(null, LongType), hiSum)
  }

  /**
   * Exact signed 128-bit addition `(hi1, lo1) + (hi2, lo2)` over nullable `(sumLo, sumHi)` slots,
   * preserving empty `(null, 0L)` and latching `hi = null` on 128-bit overflow.
   */
  private[aggregate] def add128(
      lo1: Expression,
      hi1: Expression,
      lo2: Expression,
      hi2: Expression): (Expression, Expression) = {
    val cLo1 = Coalesce(Seq(lo1, Literal(0L, LongType)))
    val cLo2 = Coalesce(Seq(lo2, Literal(0L, LongType)))
    val loSum = Add(cLo1, cLo2, SplittableAggregate.legacyEvalContext)
    val hi = add128High(cLo1, hi1, cLo2, hi2, loSum)
    (Coalesce(Seq(Add(lo1, lo2, SplittableAggregate.legacyEvalContext), lo1, lo2)), hi)
  }

  /**
   * Exact signed 128-bit `(hiBuf, loBuf)` multiplied by a non-null positive 64-bit `Long`
   * multiplicity `m >= 1`. Coalesces `loBuf` to `0L` for `scale128High` so an empty group
   * `(null, 0L)` remains `(null, 0L)` instead of latching `hi = null` via null propagation.
   */
  private[aggregate] def scale128(
      loBuf: Expression,
      hiBuf: Expression,
      m: Expression): Seq[Expression] = {
    val cLo = Coalesce(Seq(loBuf, Literal(0L, LongType)))
    val prodHi = StaticInvoke(
      classOf[DeferredIntegralSum],
      LongType,
      "scale128High",
      Seq(cLo, hiBuf, m),
      Seq(LongType, LongType, LongType),
      returnNullable = true)
    Seq(Multiply(loBuf, m, SplittableAggregate.legacyEvalContext), prodHi)
  }

  /**
   * Signed high 64 bits of `(hi, lo) * m` for `m >= 1`, returning `null` on 128-bit overflow
   * without throwing exceptions. When `hi < 0`, rewrites `hi * m + uHi` as
   * `(hi + 1) * m + (uHi - m)` so neither intermediate term spuriously underflows `Long.MinValue`
   * when the true product fits.
   */
  def scale128High(lo: Long, hi: Long, m: Long): java.lang.Long = {
    if (m < 1L) {
      return null
    }
    val uHi = UnsignedMath.multiplyHigh(lo, m)
    val factor = if (hi < 0L) hi + 1L else hi
    val addend = if (hi < 0L) uHi - m else uHi
    val pLo = factor * m
    if (Math.multiplyHigh(factor, m) != (pLo >> 63)) {
      return null
    }
    val res = pLo + addend
    if (((pLo ^ res) & (addend ^ res)) < 0L) {
      return null
    }
    java.lang.Long.valueOf(res)
  }
}
