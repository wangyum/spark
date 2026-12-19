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

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.trees.CurrentOrigin
import org.apache.spark.sql.types._

/**
 * Algebraic descriptor for an [[AggregateFunction]] that can be split across an inner equi-join
 * into a map-side `PartialAggregate` and a post-join merge, with optional multiplicity scaling
 * `m >= 1` when the opposite join side is partially aggregated.
 *
 * Centralizes pushability, target partial function substitution (e.g. `DeferredIntegralSum`),
 * multiplicity requirement, partial-buffer scaling, and unpushed single-row scaling in one place,
 * keeping [[MergeBuffer]] a generic, function-agnostic monoid adapter.
 */
private[optimizer] sealed trait SplittableAggregate {

  /** The `DeclarativeAggregate` executed in `PartialAggregate` and merged via [[MergeBuffer]]. */
  def targetFunction: DeclarativeAggregate

  /** Whether join multiplicity `m >= 1` from an opposite pushed side changes the result. */
  def needsMultiplicity: Boolean

  /**
   * Builds the post-join `AggregateFunction` when the owning join side WAS pushed into a
   * `PartialAggregate` producing `bufferAttrs`.
   */
  final def mergeFromPartial(
      bufferAttrs: Seq[Attribute],
      multiplicity: Option[Expression],
      materializeBuffer: Expression => Attribute): AggregateFunction = {
    val rawInputs = multiplicity.map(scalePartialBuffers(bufferAttrs, _)).getOrElse(bufferAttrs)
    MergeBuffer.of(
      targetFunction,
      SplittableAggregate.materializeSharedBuffers(targetFunction, rawInputs, materializeBuffer))
  }

  /**
   * Builds the post-join `AggregateFunction` when the owning join side was NOT pushed and the
   * opposite side was pushed with multiplicity `m`.
   */
  def mergeFromSingleRow(
      multiplicity: Expression,
      materializeInput: Expression => Attribute,
      materializeBuffer: Expression => Attribute): AggregateFunction

  protected def scalePartialBuffers(
      bufferAttrs: Seq[Attribute],
      multiplicity: Expression): Seq[Expression] = bufferAttrs
}

private[optimizer] object SplittableAggregate {

  private val legacyEvalContext =
    NumericEvalContext(EvalMode.LEGACY, allowDecimalPrecisionLoss = true)

  private def castIfNeeded(e: Expression, dt: DataType): Expression =
    if (e.dataType == dt) e else Cast(e, dt)

  private def isLeafInput(e: Expression): Boolean =
    e.isInstanceOf[Attribute] || e.isInstanceOf[Literal]

  private def scaleDouble(value: Expression, m: Expression): Expression =
    Multiply(value, Cast(m, DoubleType), legacyEvalContext)

  // Multiply a DecimalType(p, s) sum buffer by a non-null Long multiplicity m >= 1 without
  // truncating scale (allowDecimalPrecisionLoss = false) and without throwing on overflow
  // (nullOnOverflow = true -> deferred to CheckOverflowInSum / DecimalDivideWithOverflowCheck).
  private def scaleDecimal(
      sumExpr: Expression,
      m: Expression,
      targetType: DecimalType): Expression = {
    val mul = Multiply(
      sumExpr,
      Cast(m, DecimalType.LongDecimal),
      NumericEvalContext(EvalMode.LEGACY, allowDecimalPrecisionLoss = false))
    if (mul.dataType == targetType) mul else CheckOverflow(mul, targetType, nullOnOverflow = true)
  }

  private def scaleCount(
      fn: AggregateFunction,
      countExpr: Expression,
      m: Expression): Expression = {
    // Match Count.mergeExpressions / Average.mergeExpressions: follow session ANSI/LEGACY overflow
    // mode (never TRY) so count never becomes null (which NPEs DecimalDivideWithOverflowCheck).
    val scaled = CurrentOrigin.withOrigin(fn.origin)(Multiply(countExpr, m))
    scaled.copyTagsFrom(fn)
    scaled
  }

  /**
   * Materializes any non-leaf buffer expression whose slot is referenced more than once in
   * `targetFn.mergeExpressions` (e.g. `Sum(Decimal)`'s `scaleDecimal` or `DeferredIntegralSum`'s
   * low-word product), preventing duplicate evaluation without function-specific branches in
   * [[MergeBuffer]].
   */
  private def materializeSharedBuffers(
      targetFn: DeclarativeAggregate,
      bufferExprs: Seq[Expression],
      materializeBuffer: Expression => Attribute): Seq[Expression] = {
    val refCounts = targetFn.mergeExpressions
      .flatMap(_.collect { case a: Attribute => a.exprId })
      .groupBy(identity)
      .view.mapValues(_.size)
    targetFn.inputAggBufferAttributes.zip(bufferExprs).map { case (inputAttr, expr) =>
      if (!isLeafInput(expr) && refCounts.getOrElse(inputAttr.exprId, 0) > 1) {
        materializeBuffer(expr)
      } else {
        expr
      }
    }
  }

  def unapply(ae: AggregateExpression): Option[SplittableAggregate] = ae match {
    case AggregateExpression(fn, Complete, false, None, _) => fn match {
      case s @ Sum(e, _) if e.dataType.isInstanceOf[NumericType] => Some(SumFamily(s))
      case a @ Average(e, _) if e.dataType.isInstanceOf[NumericType] => Some(AverageFamily(a))
      case c: Count => Some(CountFamily(c))
      case f @ (_: Min | _: Max | _: First | _: Last) =>
        Some(Idempotent(f.asInstanceOf[DeclarativeAggregate]))
      case _ => None
    }
    case _ => None
  }

  private final case class Idempotent(targetFunction: DeclarativeAggregate)
    extends SplittableAggregate {

    override def needsMultiplicity: Boolean = false

    override def mergeFromSingleRow(
        multiplicity: Expression,
        materializeInput: Expression => Attribute,
        materializeBuffer: Expression => Attribute): AggregateFunction = targetFunction
  }

  private final case class CountFamily(c: Count) extends SplittableAggregate {

    override def targetFunction: DeclarativeAggregate = c

    override def needsMultiplicity: Boolean = true

    override protected def scalePartialBuffers(
        bufferAttrs: Seq[Attribute],
        multiplicity: Expression): Seq[Expression] =
      Seq(scaleCount(c, bufferAttrs.head, multiplicity))

    override def mergeFromSingleRow(
        multiplicity: Expression,
        materializeInput: Expression => Attribute,
        materializeBuffer: Expression => Attribute): AggregateFunction = {
      val singleCount = c.children.filter(_.nullable).map(IsNull).reduceOption(Or)
        .map(If(_, Literal(0L), multiplicity)).getOrElse(multiplicity)
      MergeBuffer.of(c, Seq(singleCount))
    }
  }

  private final case class SumFamily(s: Sum) extends SplittableAggregate {

    override lazy val targetFunction: DeclarativeAggregate =
      if ((s.evalContext.evalMode == EvalMode.ANSI || s.evalContext.evalMode == EvalMode.TRY) &&
          s.dataType.isInstanceOf[IntegralType]) {
        val deferred = CurrentOrigin.withOrigin(s.origin) {
          DeferredIntegralSum(s.child, s.evalContext)
        }
        deferred.copyTagsFrom(s)
        deferred
      } else {
        s
      }

    override def needsMultiplicity: Boolean = true

    override protected def scalePartialBuffers(
        bufferAttrs: Seq[Attribute],
        multiplicity: Expression): Seq[Expression] = targetFunction match {
      case _: DeferredIntegralSum =>
        val Seq(loBuf, hiBuf, isEmptyBuf) = bufferAttrs
        DeferredIntegralSum.scale128(loBuf, hiBuf, isEmptyBuf, multiplicity)
      case _ => s.dataType match {
        case dt: DecimalType =>
          val Seq(sumBuf, isEmptyBuf) = bufferAttrs
          // Skip Decimal multiplication on an empty partial buffer (sumBuf == 0).
          Seq(If(isEmptyBuf, Literal.default(dt), scaleDecimal(sumBuf, multiplicity, dt)),
            isEmptyBuf)
        case LongType if s.evalContext.evalMode == EvalMode.LEGACY =>
          Seq(Multiply(bufferAttrs.head, multiplicity, legacyEvalContext))
        case DoubleType =>
          Seq(scaleDouble(bufferAttrs.head, multiplicity))
        case other =>
          throw SparkException.internalError(
            s"Unsupported Sum($other, ${s.evalContext.evalMode}) in SplittableAggregate")
      }
    }

    override def mergeFromSingleRow(
        multiplicity: Expression,
        materializeInput: Expression => Attribute,
        materializeBuffer: Expression => Attribute): AggregateFunction = targetFunction match {
      case dis: DeferredIntegralSum =>
        // Any signed 64-bit Long `v` times positive 64-bit `m >= 1` fits strictly inside signed
        // 128-bit, so `(v * m, Math.multiplyHigh(v, m))` is exact without 128-bit `scale128`.
        val child = if (isLeafInput(s.child)) s.child else materializeInput(s.child)
        val v = castIfNeeded(if (child.nullable) KnownNotNull(child) else child, LongType)
        val prodLo = Multiply(v, multiplicity, legacyEvalContext)
        val prodHi = DeferredIntegralSum.signedMultiplyHigh(v, multiplicity)
        val bufs = if (child.nullable) {
          Seq(If(IsNull(child), Literal(0L), prodLo), If(IsNull(child), Literal(0L), prodHi),
            IsNull(child))
        } else {
          Seq(prodLo, prodHi, Literal(false))
        }
        MergeBuffer.of(dis, materializeSharedBuffers(dis, bufs, materializeBuffer))
      case _ => s.dataType match {
        case dt: DecimalType =>
          val child = if (isLeafInput(s.child)) s.child else materializeInput(s.child)
          val v = castIfNeeded(if (child.nullable) KnownNotNull(child) else child, dt)
          val scaled = scaleDecimal(v, multiplicity, dt)
          val bufs = if (child.nullable) {
            Seq(If(IsNull(child), Literal.default(dt), scaled), IsNull(child))
          } else {
            Seq(scaled, Literal(false))
          }
          MergeBuffer.of(s, materializeSharedBuffers(s, bufs, materializeBuffer))
        case LongType if s.evalContext.evalMode == EvalMode.LEGACY =>
          // Native Sum(x * m) avoids an unnecessary MergeBuffer wrapper.
          val scaled = Multiply(castIfNeeded(s.child, LongType), multiplicity, legacyEvalContext)
          val rewritten = CurrentOrigin.withOrigin(s.origin)(s.copy(child = scaled))
          rewritten.copyTagsFrom(s)
          rewritten
        case DoubleType =>
          val scaled = scaleDouble(castIfNeeded(s.child, DoubleType), multiplicity)
          val rewritten = CurrentOrigin.withOrigin(s.origin)(s.copy(child = scaled))
          rewritten.copyTagsFrom(s)
          rewritten
        case other =>
          throw SparkException.internalError(
            s"Unsupported Sum($other, ${s.evalContext.evalMode}) in SplittableAggregate")
      }
    }
  }

  private final case class AverageFamily(a: Average) extends SplittableAggregate {

    override def targetFunction: DeclarativeAggregate = a

    override def needsMultiplicity: Boolean = true

    override protected def scalePartialBuffers(
        bufferAttrs: Seq[Attribute],
        multiplicity: Expression): Seq[Expression] = {
      val Seq(sumBuf, countBuf) = bufferAttrs
      val scaledSum = a.sumDataType match {
        case dt: DecimalType => scaleDecimal(sumBuf, multiplicity, dt)
        case DoubleType => scaleDouble(sumBuf, multiplicity)
        case other =>
          throw SparkException.internalError(s"Unsupported Average($other) in SplittableAggregate")
      }
      Seq(scaledSum, scaleCount(a, countBuf, multiplicity))
    }

    override def mergeFromSingleRow(
        multiplicity: Expression,
        materializeInput: Expression => Attribute,
        materializeBuffer: Expression => Attribute): AggregateFunction = {
      val child = if (isLeafInput(a.child)) a.child else materializeInput(a.child)
      val dt = a.sumDataType
      val v = castIfNeeded(if (child.nullable) KnownNotNull(child) else child, dt)
      val scaled = dt match {
        case dec: DecimalType => scaleDecimal(v, multiplicity, dec)
        case DoubleType => scaleDouble(v, multiplicity)
        case other =>
          throw SparkException.internalError(s"Unsupported Average($other) in SplittableAggregate")
      }
      val bufs = if (child.nullable) {
        Seq(If(IsNull(child), Literal.default(dt), scaled),
          If(IsNull(child), Literal(0L), multiplicity))
      } else {
        Seq(scaled, multiplicity)
      }
      MergeBuffer.of(a, materializeSharedBuffers(a, bufs, materializeBuffer))
    }
  }
}
