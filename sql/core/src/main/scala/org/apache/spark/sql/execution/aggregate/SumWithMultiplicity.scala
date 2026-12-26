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
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{DeclarativeAggregate, Sum}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.trees.{BinaryLike, CurrentOrigin}
import org.apache.spark.sql.errors.ExecutionErrors
import org.apache.spark.sql.types.{DataType, LongType, ObjectType}

/** ANSI integral SUM over run-length encoded rows. Only the update differs from native SUM. */
private[sql] case class SumWithMultiplicity(
    left: Expression,
    right: Expression,
    evalContext: NumericEvalContext)
  extends DeclarativeAggregate with BinaryLike[Expression] with SupportQueryContext {

  private lazy val sum = {
    val delegate = CurrentOrigin.withOrigin(origin)(Sum(left, evalContext))
    delegate.copyTagsFrom(this)
    delegate
  }

  override def dataType: DataType = LongType
  override def nullable: Boolean = true
  override def initQueryContext(): Option[QueryContext] = Some(origin.context)
  override lazy val aggBufferAttributes: Seq[AttributeReference] = sum.aggBufferAttributes
  override lazy val inputAggBufferAttributes: Seq[AttributeReference] = sum.inputAggBufferAttributes
  override lazy val initialValues: Seq[Expression] = sum.initialValues
  override lazy val mergeExpressions: Seq[Expression] = sum.mergeExpressions
  override lazy val evaluateExpression: Expression = sum.evaluateExpression

  override lazy val updateExpressions: Seq[Expression] = {
    val current = aggBufferAttributes.head
    val contextType = ObjectType(classOf[QueryContext])
    val updated = StaticInvoke(
      classOf[SumWithMultiplicity],
      LongType,
      "addRepeated",
      Seq(Coalesce(Seq(current, Literal(0L))), Cast(left, LongType), right,
        Literal.fromObject(getContextOrNull(), contextType)),
      inputTypes = Seq(LongType, LongType, LongType, contextType),
      propagateNull = false,
      returnNullable = false)
    Seq(if (left.nullable) If(IsNull(left), current, updated) else updated)
  }

  override protected def withNewChildrenInternal(
      newLeft: Expression,
      newRight: Expression): SumWithMultiplicity = copy(left = newLeft, right = newRight)
}

private[sql] object SumWithMultiplicity {
  def addRepeated(current: Long, value: Long, count: Long, context: QueryContext): Long = {
    // Repeated addition of a fixed value is monotone. Check the exact endpoint, since checking
    // value * count alone would overflow even when the running sum offsets the product.
    val product = value * count
    val result = current + product
    val carry = if (java.lang.Long.compareUnsigned(result, product) < 0) 1L else 0L
    val high = Math.multiplyHigh(value, count) + (current >> 63) + carry
    if (high != (result >> 63)) {
      throw ExecutionErrors.arithmeticOverflowError("long overflow", "try_add", context)
    }
    result
  }

  def throwLongOverflow(unused: Boolean, context: QueryContext): Long = {
    throw ExecutionErrors.arithmeticOverflowError("long overflow", "try_add", context)
  }
}
