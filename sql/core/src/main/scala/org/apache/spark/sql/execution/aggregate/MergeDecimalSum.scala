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

package org.apache.spark.sql.execution.aggregate

import org.apache.spark.QueryContext
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.DeclarativeAggregate
import org.apache.spark.sql.catalyst.trees.BinaryLike
import org.apache.spark.sql.types.{BooleanType, DecimalType}

/**
 * Merges partial decimal SUM buffers `(sum, isEmpty)` produced below a join, preserving the
 * original decimal SUM result type and final overflow checking semantics.
 */
private[sql] case class MergeDecimalSum(
    left: Expression,
    right: Expression,
    evalContext: NumericEvalContext)
  extends DeclarativeAggregate with BinaryLike[Expression] with SupportQueryContext {

  override def dataType: DecimalType = left.dataType.asInstanceOf[DecimalType]
  override def nullable: Boolean = true

  override def initQueryContext(): Option[QueryContext] =
    if (evalContext.evalMode == EvalMode.ANSI) Some(origin.context) else None

  private lazy val sum = AttributeReference("sum", dataType)()
  private lazy val isEmpty = AttributeReference("isEmpty", BooleanType, nullable = false)()
  private lazy val zero = Literal.default(dataType)

  override lazy val aggBufferAttributes: Seq[AttributeReference] = sum :: isEmpty :: Nil
  override lazy val initialValues: Seq[Expression] = Seq(zero, Literal(true, BooleanType))

  override lazy val updateExpressions: Seq[Expression] = {
    val bufferOverflow = !isEmpty && sum.isNull
    val inputOverflow = !right && left.isNull
    val updatedSum = If(
      right,
      sum,
      If(
        bufferOverflow || inputOverflow,
        Literal.create(null, dataType),
        DecimalAddNoOverflowCheck(KnownNotNull(sum), KnownNotNull(left), dataType)))
    Seq(updatedSum, isEmpty && right)
  }

  override lazy val mergeExpressions: Seq[Expression] = {
    val bufferOverflow = !isEmpty.left && sum.left.isNull
    val inputOverflow = !isEmpty.right && sum.right.isNull
    Seq(
      If(
        bufferOverflow || inputOverflow,
        Literal.create(null, dataType),
        DecimalAddNoOverflowCheck(KnownNotNull(sum.left), KnownNotNull(sum.right), dataType)),
      isEmpty.left && isEmpty.right)
  }

  override lazy val evaluateExpression: Expression = {
    val checkOverflowInSum =
      CheckOverflowInSum(sum, dataType, evalContext.evalMode != EvalMode.ANSI, getContextOrNull())
    If(isEmpty, Literal.create(null, dataType), checkOverflowInSum)
  }

  override protected def withNewChildrenInternal(
      newLeft: Expression,
      newRight: Expression): MergeDecimalSum = copy(left = newLeft, right = newRight)
}
