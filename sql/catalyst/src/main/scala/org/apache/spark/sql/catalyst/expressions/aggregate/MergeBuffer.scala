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

import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.trees.CurrentOrigin
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.types.{DataType, LongType}

/**
 * Generic [[DeclarativeAggregate]] N-semimodule / monoid adapter that merges and finalizes
 * pre-built aggregation buffers (or lifted single-row inputs when `fromSingleRow` is true) inside
 * a standard `Aggregate` (typically separated from upstream `PartialAggregate`s by a `Join`).
 *
 * Multiplicity scaling (`mults`) and single-row lifting (`fromSingleRow`) are encapsulated inside
 * `updateExpressions` by delegating to [[SplittableAggregate.scaleBuffer]] and
 * [[SplittableAggregate.liftSingleRow]], keeping `MergeBuffer` function-agnostic and keeping
 * logical plans / `EXPLAIN` output free of synthetic buffer projections or internal scaling calls.
 * Construct via [[MergeBuffer.of]] so `aggFunc`'s original children are stripped to typed null
 * placeholders and `MergeBuffer.references` contains only `bufferInputs ++ mults`.
 */
case class MergeBuffer(
    aggFunc: DeclarativeAggregate,
    bufferInputs: Seq[Expression],
    mults: Seq[Expression] = Nil,
    fromSingleRow: Boolean = false)
  extends DeclarativeAggregate {

  private lazy val targetFn: DeclarativeAggregate = aggFunc match {
    case sa: SplittableAggregate => sa.partialAggregateFunction
    case other => other
  }

  override def children: Seq[Expression] = bufferInputs ++ mults

  override def prettyName: String = s"merge_${targetFn.prettyName}"

  override def dataType: DataType = targetFn.dataType

  override def nullable: Boolean = targetFn.nullable

  override def defaultResult: Option[Literal] = targetFn.defaultResult

  override lazy val resolved: Boolean =
    aggFunc.resolved && childrenResolved && checkInputDataTypes().isSuccess

  override lazy val canonicalized: Expression = {
    val normalizedAggFunc = aggFunc.transform {
      case a: AttributeReference => a.withExprId(ExprId(0))
    }.canonicalized.asInstanceOf[DeclarativeAggregate]
    withCanonicalizedChildren.asInstanceOf[MergeBuffer].copy(aggFunc = normalizedAggFunc)
  }

  override def checkInputDataTypes(): TypeCheckResult = {
    if ((mults.nonEmpty || fromSingleRow) && !aggFunc.isInstanceOf[SplittableAggregate]) {
      return TypeCheckResult.TypeCheckFailure(
        s"MergeBuffer with mults/fromSingleRow requires SplittableAggregate, " +
          s"got ${aggFunc.prettyName}")
    }
    val expected = if (fromSingleRow) {
      aggFunc.children.map(_.dataType)
    } else {
      targetFn.aggBufferAttributes.map(_.dataType)
    }
    val inputsMatch = bufferInputs.length == expected.length &&
      bufferInputs.zip(expected).forall { case (c, dt) =>
        DataTypeUtils.equalsIgnoreNullability(c.dataType, dt)
      }
    val multsMatch = mults.forall(_.dataType == LongType)
    if (inputsMatch && multsMatch) {
      TypeCheckResult.TypeCheckSuccess
    } else if (!inputsMatch) {
      TypeCheckResult.TypeCheckFailure(
        s"MergeBuffer invalid inputs for ${targetFn.prettyName}: expected types " +
          s"(${expected.map(_.simpleString).mkString(", ")}) " +
          s"but got (${bufferInputs.map(_.dataType.simpleString).mkString(", ")})")
    } else {
      TypeCheckResult.TypeCheckFailure(
        s"MergeBuffer multiplicities must be LongType, got " +
          s"(${mults.map(_.dataType.simpleString).mkString(", ")})")
    }
  }

  override lazy val aggBufferAttributes: Seq[AttributeReference] =
    targetFn.aggBufferAttributes.map(_.newInstance())

  override lazy val initialValues: Seq[Expression] = targetFn.initialValues

  private lazy val leftBufferMap: AttributeMap[AttributeReference] =
    AttributeMap(targetFn.aggBufferAttributes.zip(aggBufferAttributes))

  private def bindBuffers(rightInputs: Seq[Expression]): Seq[Expression] = {
    val rightMap = AttributeMap(targetFn.inputAggBufferAttributes.zip(rightInputs))
    targetFn.mergeExpressions.map(_.transform {
      case a: Attribute => leftBufferMap.getOrElse(a, rightMap.getOrElse(a, a))
    })
  }

  override lazy val updateExpressions: Seq[Expression] = {
    val initialBufs: Seq[Expression] = if (fromSingleRow) {
      val rebound = targetFn.withNewChildren(bufferInputs).asInstanceOf[DeclarativeAggregate]
      SplittableAggregate.liftSingleRow(rebound)
    } else {
      bufferInputs
    }
    val scaledBufs: Seq[Expression] = aggFunc match {
      case sa: SplittableAggregate if sa.needsMultiplicity && mults.nonEmpty =>
        mults.foldLeft(initialBufs)(sa.scaleBuffer)
      case _ =>
        initialBufs
    }
    bindBuffers(scaledBufs)
  }

  override lazy val mergeExpressions: Seq[Expression] = bindBuffers(inputAggBufferAttributes)

  override lazy val evaluateExpression: Expression =
    targetFn.evaluateExpression.transform {
      case a: Attribute => leftBufferMap.getOrElse(a, a)
    }

  override def flatArguments: Iterator[Any] = children.iterator

  override def toString: String = toAggString(isDistinct = false)

  override def toAggString(isDistinct: Boolean): String = {
    val start = if (isDistinct) "(distinct " else "("
    val multStr = if (mults.isEmpty) "" else s", mult=[${mults.mkString(", ")}]"
    s"$prettyName$start${bufferInputs.mkString(", ")}$multStr)"
  }

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): MergeBuffer = {
    val (newBufs, newMults) = newChildren.splitAt(bufferInputs.length)
    copy(bufferInputs = newBufs, mults = newMults)
  }
}

object MergeBuffer {

  /**
   * Builds a [[MergeBuffer]] with a child-free template of `fn` so its `references` come solely
   * from `bufferInputs ++ mults` while preserving `fn`'s types, eval mode, origin, and tags.
   */
  def of(
      fn: DeclarativeAggregate,
      bufferInputs: Seq[Expression],
      mults: Seq[Expression] = Nil,
      fromSingleRow: Boolean = false): MergeBuffer = {
    val templateFn = CurrentOrigin.withOrigin(fn.origin) {
      fn match {
        case _: Count if !fromSingleRow => Count(Literal(1))
        case other =>
          val placeholderChildren = other.children.map(c => Literal.create(null, c.dataType))
          other.withNewChildren(placeholderChildren).asInstanceOf[DeclarativeAggregate]
      }
    }
    templateFn.copyTagsFrom(fn)
    CurrentOrigin.withOrigin(fn.origin) {
      MergeBuffer(templateFn, bufferInputs, mults, fromSingleRow)
    }
  }
}
