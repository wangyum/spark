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
import org.apache.spark.sql.types.DataType

/**
 * Generic [[DeclarativeAggregate]] monoid adapter that merges and finalizes pre-built aggregation
 * buffers inside a standard `Aggregate` (typically separated from an upstream `PartialAggregate`
 * by a `Join`).
 *
 * Unlike a normal `DeclarativeAggregate` whose `updateExpressions` consume raw input columns,
 * `MergeBuffer` binds `bufferExprs` directly into `aggFunc.mergeExpressions` for its update phase
 * while delegating `initialValues`, `mergeExpressions`, and `evaluateExpression` verbatim to
 * `aggFunc`. Construct via [[MergeBuffer.of]] so `aggFunc`'s original children are stripped to
 * typed null placeholders and `MergeBuffer.references` contains only `bufferExprs`.
 */
case class MergeBuffer(
    aggFunc: DeclarativeAggregate,
    bufferExprs: Seq[Expression])
  extends DeclarativeAggregate {

  override def children: Seq[Expression] = bufferExprs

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
    if (buffersMatch) {
      TypeCheckResult.TypeCheckSuccess
    } else {
      TypeCheckResult.TypeCheckFailure(
        s"MergeBuffer invalid inputs for ${aggFunc.prettyName}: expected buffer types " +
          s"(${expected.map(_.simpleString).mkString(", ")}) " +
          s"but got (${bufferExprs.map(_.dataType.simpleString).mkString(", ")})")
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

  override lazy val updateExpressions: Seq[Expression] = bindBuffers(bufferExprs)

  override lazy val mergeExpressions: Seq[Expression] = bindBuffers(inputAggBufferAttributes)

  override lazy val evaluateExpression: Expression =
    aggFunc.evaluateExpression.transform {
      case a: Attribute => leftBufferMap.getOrElse(a, a)
    }

  override def flatArguments: Iterator[Any] = children.iterator

  override def toString: String = toAggString(isDistinct = false)

  override def toAggString(isDistinct: Boolean): String = {
    val start = if (isDistinct) "(distinct " else "("
    s"$prettyName$start${bufferExprs.mkString(", ")})"
  }

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): MergeBuffer =
    copy(bufferExprs = newChildren)
}

object MergeBuffer {

  /**
   * Builds a [[MergeBuffer]] with a child-free template of `targetFn` so its `references` come
   * solely from `bufferExprs` while preserving `targetFn`'s types, eval mode, origin, and tags.
   */
  def of(targetFn: DeclarativeAggregate, bufferExprs: Seq[Expression]): MergeBuffer = {
    val templateFn = CurrentOrigin.withOrigin(targetFn.origin) {
      targetFn match {
        case _: Count => Count(Literal(1))
        case other =>
          val placeholderChildren = other.children.map(c => Literal.create(null, c.dataType))
          other.withNewChildren(placeholderChildren).asInstanceOf[DeclarativeAggregate]
      }
    }
    templateFn.copyTagsFrom(targetFn)
    CurrentOrigin.withOrigin(targetFn.origin) {
      MergeBuffer(templateFn, bufferExprs)
    }
  }
}
