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

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.trees.CurrentOrigin
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.types._

/**
 * Internal [[DeclarativeAggregate]] monoid adapter that merges/finalizes pre-aggregated
 * intermediate buffers inside a standard `Aggregate` (typically separated from where the buffers
 * were produced by a `Join`). Construct via [[MergeBuffer.fromPartialBuffers]] (merging buffer
 * columns from an upstream `PartialAggregate`) or [[MergeBuffer.fromSingleRow]] (building and
 * scaling 1-row buffers for an unpushed side).
 *
 * When `multiplicity` is `Some(m)` (a non-null `Long` count `m >= 1` produced by a
 * `PartialAggregate` on the other side of an inner equi-join), each incoming buffer is scaled by
 * `m` before being merged: `Count` and `Average.count` match `Count.mergeExpressions` /
 * `Average.mergeExpressions` by following session ANSI/LEGACY overflow mode (never TRY),
 * `DeferredIntegralSum` uses exact 128-bit multiplication, and decimal `Sum`/`Average` preserve
 * exact scale and deferred overflow semantics.
 */
case class MergeBuffer(
    aggFunc: DeclarativeAggregate,
    bufferExprs: Seq[Expression],
    multiplicity: Option[Expression] = None)
  extends DeclarativeAggregate {

  override def children: Seq[Expression] = bufferExprs ++ multiplicity.toSeq

  override def prettyName: String = s"merge_${aggFunc.prettyName}"

  override def dataType: DataType = aggFunc.dataType

  override def nullable: Boolean = aggFunc.nullable

  override def defaultResult: Option[Literal] = aggFunc.defaultResult

  override lazy val resolved: Boolean =
    aggFunc.resolved && childrenResolved && checkInputDataTypes().isSuccess

  override lazy val canonicalized: Expression = {
    val normalizedAggFunc = aggFunc.transform {
      case a: AttributeReference => a.withExprId(ExprId(0))
    }.canonicalized.asInstanceOf[DeclarativeAggregate]
    withCanonicalizedChildren.asInstanceOf[MergeBuffer].copy(aggFunc = normalizedAggFunc)
  }

  override def checkInputDataTypes(): TypeCheckResult = {
    val expected = aggFunc.aggBufferAttributes.map(_.dataType)
    val buffersMatch = bufferExprs.length == expected.length &&
      bufferExprs.zip(expected).forall { case (c, dt) =>
        DataTypeUtils.equalsIgnoreNullability(c.dataType, dt)
      }
    val multMatch = multiplicity.forall(_.dataType == LongType)
    val funcSupported = multiplicity.isEmpty || MergeBuffer.supportsMultiplicity(aggFunc)
    if (!buffersMatch || !multMatch) {
      TypeCheckResult.TypeCheckFailure(
        s"MergeBuffer invalid inputs for ${aggFunc.prettyName}: expected buffer types " +
          s"(${expected.map(_.simpleString).mkString(", ")})" +
          multiplicity.map(_ => " and LongType multiplicity").getOrElse("") +
          s" but got (${children.map(_.dataType.simpleString).mkString(", ")})")
    } else if (!funcSupported) {
      TypeCheckResult.TypeCheckFailure(
        s"MergeBuffer does not support multiplicity scaling for ${aggFunc.prettyName} " +
          s"(${aggFunc.dataType.simpleString})")
    } else {
      TypeCheckResult.TypeCheckSuccess
    }
  }

  override lazy val aggBufferAttributes: Seq[AttributeReference] =
    aggFunc.aggBufferAttributes.map(_.newInstance())

  override lazy val initialValues: Seq[Expression] = aggFunc.initialValues

  private lazy val leftBufferMap: AttributeMap[AttributeReference] =
    AttributeMap(aggFunc.aggBufferAttributes.zip(aggBufferAttributes))

  private def bindBuffers(rightInputs: Seq[Expression]): Seq[Expression] = {
    val rightMap = AttributeMap(aggFunc.inputAggBufferAttributes.zip(rightInputs))
    aggFunc.mergeExpressions.map(_.transform {
      case a: Attribute => leftBufferMap.getOrElse(a, rightMap.getOrElse(a, a))
    })
  }

  override lazy val updateExpressions: Seq[Expression] = (multiplicity, aggFunc) match {
    case (multOpt, s: Sum) if s.dataType.isInstanceOf[DecimalType] =>
      // Avoid double evaluation of `sumBuf` / `scaleDecimal` in `Sum.mergeExpressions` (which
      // references `sum.right` in both its null check and `add`). `DecimalAddNoOverflowCheck`
      // propagates nulls, so passing the right-hand sum (0 when empty, null on overflow) once
      // preserves the `(sum, isEmpty)` overflow-latching invariant.
      val dt = s.dataType.asInstanceOf[DecimalType]
      val Seq(leftSum, leftIsEmpty) = aggBufferAttributes
      val Seq(sumBuf, isEmptyBuf) = bufferExprs
      val rhs = multOpt.map { m =>
        If(isEmptyBuf, Literal.default(dt), MergeBuffer.scaleDecimal(sumBuf, m, dt))
      }.getOrElse(sumBuf)
      Seq(DecimalAddNoOverflowCheck(leftSum, rhs, dt), And(leftIsEmpty, isEmptyBuf))
    case (None, _) =>
      bindBuffers(bufferExprs)
    case (Some(m), _: Count) =>
      val scaled = CurrentOrigin.withOrigin(aggFunc.origin) {
        Multiply(bufferExprs.head, m)
      }
      scaled.copyTagsFrom(aggFunc)
      bindBuffers(Seq(scaled))
    case (Some(m), _: DeferredIntegralSum) =>
      val Seq(loBuf, hiBuf, isEmptyBuf) = bufferExprs
      bindBuffers(DeferredIntegralSum.scale128(loBuf, hiBuf, isEmptyBuf, m))
    case (Some(m), s: Sum) =>
      val scaled = s.dataType match {
        case LongType if s.evalContext.evalMode == EvalMode.LEGACY =>
          Multiply(bufferExprs.head, m, MergeBuffer.legacyEvalContext)
        case DoubleType =>
          MergeBuffer.scaleDouble(bufferExprs.head, m)
        case other =>
          throw SparkException.internalError(
            s"Unsupported Sum($other, ${s.evalContext.evalMode}) in MergeBuffer")
      }
      bindBuffers(Seq(scaled))
    case (Some(m), a: Average) =>
      val Seq(sumBuf, countBuf) = bufferExprs
      val scaledSum = a.sumDataType match {
        case dt: DecimalType => MergeBuffer.scaleDecimal(sumBuf, m, dt)
        case DoubleType => MergeBuffer.scaleDouble(sumBuf, m)
        case other =>
          throw SparkException.internalError(s"Unsupported Average($other) in MergeBuffer")
      }
      // Match Average.mergeExpressions: count always uses session ANSI/LEGACY mode (never TRY),
      // because DecimalDivideWithOverflowCheck requires a non-null count denominator.
      val scaledCount = CurrentOrigin.withOrigin(a.origin) {
        Multiply(countBuf, m)
      }
      scaledCount.copyTagsFrom(a)
      bindBuffers(Seq(scaledSum, scaledCount))
    case (Some(_), other) =>
      throw SparkException.internalError(
        s"Unsupported aggregate function $other in MergeBuffer")
  }

  override lazy val mergeExpressions: Seq[Expression] = bindBuffers(inputAggBufferAttributes)

  override lazy val evaluateExpression: Expression =
    aggFunc.evaluateExpression.transform {
      case a: Attribute => leftBufferMap.getOrElse(a, a)
    }

  override def flatArguments: Iterator[Any] = children.iterator

  override def toString: String = toAggString(isDistinct = false)

  override def toAggString(isDistinct: Boolean): String = {
    val start = if (isDistinct) "(distinct " else "("
    val bufStr = bufferExprs.mkString(", ")
    multiplicity match {
      case Some(m) => s"$prettyName$start$bufStr; mult=$m)"
      case None => s"$prettyName$start$bufStr)"
    }
  }

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): MergeBuffer = {
    if (multiplicity.isDefined) {
      copy(bufferExprs = newChildren.init, multiplicity = Some(newChildren.last))
    } else {
      copy(bufferExprs = newChildren, multiplicity = None)
    }
  }
}

object MergeBuffer {

  private val legacyEvalContext =
    NumericEvalContext(EvalMode.LEGACY, allowDecimalPrecisionLoss = true)

  private def castIfNeeded(e: Expression, dt: DataType): Expression =
    if (e.dataType == dt) e else Cast(e, dt)

  /**
   * Builds a [[MergeBuffer]] merging pre-aggregated partial buffer attributes from an upstream
   * `PartialAggregate`, optionally scaled by the opposite join side's row multiplicity.
   */
  def fromPartialBuffers(
      targetFn: DeclarativeAggregate,
      bufferAttrs: Seq[Attribute],
      multiplicity: Option[Expression]): MergeBuffer = {
    CurrentOrigin.withOrigin(targetFn.origin) {
      MergeBuffer(toTemplateFunction(targetFn), bufferAttrs, multiplicity)
    }
  }

  /**
   * Builds a [[MergeBuffer]] for a non-idempotent aggregate whose owning side was NOT pushed,
   * pre-scaling each incoming single row by the opposite pushed side's `multiplicity` directly
   * into buffer expressions (passing `multiplicity = None` to avoid redundant `If` wrappers,
   * 128-bit `scale128`, or scaling NULL inputs).
   */
  def fromSingleRow(
      targetFn: DeclarativeAggregate,
      multiplicity: Expression): MergeBuffer = {
    CurrentOrigin.withOrigin(targetFn.origin) {
      MergeBuffer(
        toTemplateFunction(targetFn),
        scaledSingleRowBuffers(targetFn, multiplicity),
        None)
    }
  }

  private def toTemplateFunction(targetFn: DeclarativeAggregate): DeclarativeAggregate = {
    val templateFn = CurrentOrigin.withOrigin(targetFn.origin) {
      targetFn match {
        case _: Count => Count(Literal(1))
        case other =>
          val placeholderChildren = other.children.map(c => Literal.create(null, c.dataType))
          other.withNewChildren(placeholderChildren).asInstanceOf[DeclarativeAggregate]
      }
    }
    templateFn.copyTagsFrom(targetFn)
    templateFn
  }

  private def scaledSingleRowBuffers(
      fn: DeclarativeAggregate,
      m: Expression): Seq[Expression] = fn match {
    case Count(exprs) =>
      val singleCount = exprs.filter(_.nullable).map(IsNull).reduceOption(Or)
        .map(If(_, Literal(0L), m)).getOrElse(m)
      Seq(singleCount)
    case DeferredIntegralSum(child, _) =>
      // Any signed 64-bit Long `v` times positive 64-bit `m >= 1` lies strictly in
      // [-2^126 + 2^63, 2^126 - 2^64 + 1] subset of [-2^127, 2^127 - 1], so it never overflows
      // 128-bit and `(v * m, Math.multiplyHigh(v, m))` is exact without 128-bit `scale128`.
      val v = castIfNeeded(if (child.nullable) KnownNotNull(child) else child, LongType)
      val prodLo = Multiply(v, m, legacyEvalContext)
      val prodHi = DeferredIntegralSum.signedMultiplyHigh(v, m)
      if (child.nullable) {
        Seq(
          If(IsNull(child), Literal(0L), prodLo),
          If(IsNull(child), Literal(0L), prodHi),
          IsNull(child))
      } else {
        Seq(prodLo, prodHi, Literal(false))
      }
    case s @ Sum(child, _) => s.dataType match {
      case dt: DecimalType =>
        val v = castIfNeeded(if (child.nullable) KnownNotNull(child) else child, dt)
        val scaled = scaleDecimal(v, m, dt)
        if (child.nullable) {
          Seq(If(IsNull(child), Literal.default(dt), scaled), IsNull(child))
        } else {
          Seq(scaled, Literal(false))
        }
      case LongType if s.evalContext.evalMode == EvalMode.LEGACY =>
        Seq(Multiply(castIfNeeded(child, LongType), m, legacyEvalContext))
      case DoubleType =>
        Seq(scaleDouble(castIfNeeded(child, DoubleType), m))
      case other =>
        throw SparkException.internalError(
          s"Unsupported Sum($other, ${s.evalContext.evalMode}) in MergeBuffer.fromSingleRow")
    }
    case a @ Average(child, _) =>
      val dt = a.sumDataType
      val v = castIfNeeded(if (child.nullable) KnownNotNull(child) else child, dt)
      val scaled = dt match {
        case dec: DecimalType => scaleDecimal(v, m, dec)
        case DoubleType => scaleDouble(v, m)
        case other =>
          throw SparkException.internalError(
            s"Unsupported Average($other) in MergeBuffer.fromSingleRow")
      }
      if (child.nullable) {
        Seq(If(IsNull(child), Literal.default(dt), scaled), If(IsNull(child), Literal(0L), m))
      } else {
        Seq(scaled, m)
      }
    case other =>
      throw SparkException.internalError(
        s"Unsupported aggregate function $other in MergeBuffer.fromSingleRow")
  }

  private def scaleDouble(value: Expression, m: Expression): Expression =
    Multiply(value, Cast(m, DoubleType), legacyEvalContext)

  private def supportsMultiplicity(aggFunc: DeclarativeAggregate): Boolean = aggFunc match {
    case _: Count | _: DeferredIntegralSum => true
    case s: Sum => s.dataType match {
      case _: DecimalType | DoubleType => true
      case LongType => s.evalContext.evalMode == EvalMode.LEGACY
      case _ => false
    }
    case a: Average => a.sumDataType match {
      case _: DecimalType | DoubleType => true
      case _ => false
    }
    case _ => false
  }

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
    if (mul.dataType == targetType) {
      mul
    } else {
      CheckOverflow(mul, targetType, nullOnOverflow = true)
    }
  }
}
