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
import org.apache.spark.sql.internal.SQLConf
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
 * `m` before being merged: `Count` and `Average.count` overflow according to `failOnCountOverflow`
 * (matching session ANSI/LEGACY modes, never TRY), `DeferredIntegralSum` uses exact 128-bit
 * multiplication, and decimal `Sum`/`Average` preserve exact scale and deferred overflow semantics.
 */
case class MergeBuffer(
    aggFunc: DeclarativeAggregate,
    bufferExprs: Seq[Expression],
    multiplicity: Option[Expression] = None,
    failOnCountOverflow: Boolean = SQLConf.get.ansiEnabled)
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
    val canonicalFail =
      multiplicity.isDefined &&
        (aggFunc.isInstanceOf[Count] || aggFunc.isInstanceOf[Average]) &&
        failOnCountOverflow
    withCanonicalizedChildren.asInstanceOf[MergeBuffer]
      .copy(aggFunc = normalizedAggFunc, failOnCountOverflow = canonicalFail)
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

  override lazy val updateExpressions: Seq[Expression] = multiplicity match {
    case None =>
      bindBuffers(bufferExprs)
    case Some(m) =>
      aggFunc match {
        case s: Sum if s.dataType.isInstanceOf[DecimalType] =>
          // Avoid double evaluation of `scaleDecimal` that occurs when substituting into
          // `Sum.mergeExpressions` (which references `sum.right` both in its null check and in
          // `add`). `DecimalAddNoOverflowCheck` propagates nulls, so passing `scaledSum` (0 when
          // empty, null on overflow) once preserves the `(sum, isEmpty)` overflow-latching
          // invariant while evaluating `scaleDecimal` at most once per row.
          val dt = s.dataType.asInstanceOf[DecimalType]
          val Seq(leftSum, leftIsEmpty) = aggBufferAttributes
          val Seq(sumBuf, isEmptyBuf) = bufferExprs
          val scaledSum =
            If(isEmptyBuf, Literal.default(dt), MergeBuffer.scaleDecimal(sumBuf, m, dt))
          Seq(
            DecimalAddNoOverflowCheck(leftSum, scaledSum, dt),
            And(leftIsEmpty, isEmptyBuf))
        case _: Count =>
          val scaled = CurrentOrigin.withOrigin(aggFunc.origin) {
            Multiply(bufferExprs.head, m, MergeBuffer.countEvalContext(failOnCountOverflow))
          }
          bindBuffers(Seq(scaled))
        case _: DeferredIntegralSum =>
          val Seq(loBuf, hiBuf, isEmptyBuf) = bufferExprs
          bindBuffers(DeferredIntegralSum.scale128(loBuf, hiBuf, isEmptyBuf, m))
        case s: Sum =>
          val scaled = s.dataType match {
            case LongType if s.evalContext.evalMode == EvalMode.LEGACY =>
              Multiply(bufferExprs.head, m, MergeBuffer.legacyEvalContext)
            case DoubleType =>
              Multiply(bufferExprs.head, Cast(m, DoubleType), MergeBuffer.legacyEvalContext)
            case other =>
              throw SparkException.internalError(
                s"Unsupported Sum($other, ${s.evalContext.evalMode}) in MergeBuffer")
          }
          bindBuffers(Seq(scaled))
        case a: Average =>
          val Seq(sumBuf, countBuf) = bufferExprs
          val scaledSum = a.sumDataType match {
            case dt: DecimalType => MergeBuffer.scaleDecimal(sumBuf, m, dt)
            case DoubleType =>
              Multiply(sumBuf, Cast(m, DoubleType), MergeBuffer.legacyEvalContext)
            case other =>
              throw SparkException.internalError(s"Unsupported Average($other) in MergeBuffer")
          }
          // Match Average.mergeExpressions: count always uses session ANSI/LEGACY mode (never TRY),
          // because DecimalDivideWithOverflowCheck requires a non-null count denominator.
          val scaledCount = CurrentOrigin.withOrigin(a.origin) {
            Multiply(countBuf, m, MergeBuffer.countEvalContext(failOnCountOverflow))
          }
          scaledCount.copyTagsFrom(a)
          bindBuffers(Seq(scaledSum, scaledCount))
        case other =>
          throw SparkException.internalError(
            s"Unsupported aggregate function $other in MergeBuffer")
      }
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

  private val ansiEvalContext =
    NumericEvalContext(EvalMode.ANSI, allowDecimalPrecisionLoss = true)
  private val legacyEvalContext =
    NumericEvalContext(EvalMode.LEGACY, allowDecimalPrecisionLoss = true)

  private def countEvalContext(failOnOverflow: Boolean): NumericEvalContext =
    if (failOnOverflow) ansiEvalContext else legacyEvalContext

  private def castIfNeeded(e: Expression, dt: DataType): Expression =
    if (e.dataType == dt) e else Cast(e, dt)

  /**
   * Builds a [[MergeBuffer]] merging pre-aggregated partial buffer attributes from an upstream
   * `PartialAggregate`, optionally scaled by the opposite join side's row multiplicity.
   */
  def fromPartialBuffers(
      targetFn: DeclarativeAggregate,
      bufferAttrs: Seq[Attribute],
      multiplicity: Option[Expression],
      failOnCountOverflow: Boolean): MergeBuffer = {
    CurrentOrigin.withOrigin(targetFn.origin) {
      MergeBuffer(toTemplateFunction(targetFn), bufferAttrs, multiplicity, failOnCountOverflow)
    }
  }

  /**
   * Builds a [[MergeBuffer]] for a non-idempotent aggregate whose owning side was NOT pushed,
   * scaling each incoming single row by the opposite pushed side's `multiplicity`.
   */
  def fromSingleRow(
      targetFn: DeclarativeAggregate,
      multiplicity: Expression,
      failOnCountOverflow: Boolean): MergeBuffer = {
    CurrentOrigin.withOrigin(targetFn.origin) {
      val templateFn = toTemplateFunction(targetFn)
      targetFn match {
        case Count(exprs) =>
          val singleCount = exprs.filter(_.nullable).map(IsNull).reduceOption(Or)
            .map(If(_, Literal(0L), multiplicity)).getOrElse(multiplicity)
          MergeBuffer(templateFn, Seq(singleCount), None, failOnCountOverflow)
        case other =>
          MergeBuffer(
            templateFn, singleRowBufferExprs(other), Some(multiplicity), failOnCountOverflow)
      }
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

  private def singleRowBufferExprs(fn: DeclarativeAggregate): Seq[Expression] = fn match {
    case DeferredIntegralSum(child, _) =>
      if (child.nullable) {
        val v = castIfNeeded(KnownNotNull(child), LongType)
        Seq(
          If(IsNull(child), Literal(0L), v),
          If(IsNull(child), Literal(0L), ShiftRight(v, Literal(63))),
          IsNull(child))
      } else {
        val v = castIfNeeded(child, LongType)
        Seq(v, ShiftRight(v, Literal(63)), Literal(false))
      }
    case s @ Sum(child, _) =>
      val dt = s.dataType
      if (s.shouldTrackIsEmpty) {
        if (child.nullable) {
          Seq(
            If(IsNull(child), Literal.default(dt), castIfNeeded(KnownNotNull(child), dt)),
            IsNull(child))
        } else {
          Seq(castIfNeeded(child, dt), Literal(false))
        }
      } else {
        Seq(castIfNeeded(child, dt))
      }
    case a @ Average(child, _) =>
      val dt = a.sumDataType
      if (child.nullable) {
        Seq(
          If(IsNull(child), Literal.default(dt), castIfNeeded(KnownNotNull(child), dt)),
          If(IsNull(child), Literal(0L), Literal(1L)))
      } else {
        Seq(castIfNeeded(child, dt), Literal(1L))
      }
    case other =>
      throw SparkException.internalError(
        s"Unsupported aggregate function $other in MergeBuffer.fromSingleRow")
  }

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
