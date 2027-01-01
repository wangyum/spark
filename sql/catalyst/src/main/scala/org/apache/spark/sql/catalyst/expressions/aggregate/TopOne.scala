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
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.types._

/**
 * Returns, as a struct, the first `numOutput` of `values` of the first input row of a group in
 * the sort order given by the `values` at `orderOrdinals`, `ascending` and `nullsFirst`, i.e. the
 * row that `row_number() OVER (PARTITION BY group ORDER BY ...)` numbers 1. Rows that tie on all
 * order keys are picked arbitrarily.
 *
 * It is an internal function, produced by `RewriteWindowTopOneToAggregate`: `values` are the
 * columns of the row to return, followed by the order key expressions that are not among them.
 *
 * The aggregation buffer has a slot for each of `values`, holding the best row so far, and a flag
 * telling whether any row has been seen. Neither the first row of a group nor the buffers of a
 * partial aggregation are stored in a struct, so that nothing is stored twice.
 */
case class TopOne(
    values: Seq[Expression],
    orderOrdinals: Seq[Int],
    ascending: Seq[Boolean],
    nullsFirst: Seq[Boolean],
    numOutput: Int,
    trackEmpty: Boolean = true)
  extends ReplacingBufferAggregate {
  require(orderOrdinals.nonEmpty && orderOrdinals.length == ascending.length &&
    orderOrdinals.length == nullsFirst.length && numOutput <= values.length)

  override def children: Seq[Expression] = values

  override def nullable: Boolean = true

  override def dataType: DataType = StructType(values.take(numOutput).zipWithIndex.map {
    case (v, i) => StructField(s"c$i", v.dataType, v.nullable)
  })

  override def prettyName: String = "top_one"

  override def checkInputDataTypes(): TypeCheckResult = {
    orderOrdinals.iterator.map(i => TypeUtils.checkForOrderingExpr(values(i).dataType, prettyName))
      .find(_.isFailure).getOrElse(TypeCheckResult.TypeCheckSuccess)
  }

  private lazy val best = values.zipWithIndex.map { case (v, i) =>
    AttributeReference(s"best$i", v.dataType, nullable = true)()
  }
  private lazy val hasRow = AttributeReference("hasRow", BooleanType, nullable = false)()

  // Without `trackEmpty` the buffer is the best row only: a hash aggregation inserts a group with
  // the buffer of its first row, so that no buffer is ever empty.
  private lazy val emptyFlag: Seq[AttributeReference] = if (trackEmpty) Seq(hasRow) else Nil

  override def supportsEmptyBuffer: Boolean = trackEmpty

  /** The same function for a hash aggregation that never sees an empty buffer. */
  def withoutEmptyBuffer: TopOne = copy(trackEmpty = false)

  override lazy val aggBufferAttributes: Seq[AttributeReference] = best ++ emptyFlag

  override lazy val initialValues: Seq[Expression] =
    values.map(v => Literal.create(null, v.dataType)) ++
      (if (trackEmpty) Seq(Literal(false)) else Nil)

  /** Whether the order keys of `a` sort strictly before those of `b`, both rows of values. */
  private def before(a: Seq[Expression], b: Seq[Expression]): Expression = {
    def lt(k: Int): Expression = {
      val x = a(orderOrdinals(k))
      val y = b(orderOrdinals(k))
      val cmp = if (ascending(k)) LessThan(x, y) else GreaterThan(x, y)
      val bothPresent = And(IsNotNull(x), IsNotNull(y))
      if (nullsFirst(k)) {
        Or(And(IsNull(x), IsNotNull(y)), And(bothPresent, cmp))
      } else {
        Or(And(IsNotNull(x), IsNull(y)), And(bothPresent, cmp))
      }
    }
    val last = orderOrdinals.length - 1
    (0 until last).reverse.foldLeft(lt(last)) { (rest, k) =>
      val x = a(orderOrdinals(k))
      val y = b(orderOrdinals(k))
      Or(lt(k), And(EqualNullSafe(x, y), rest))
    }
  }

  private lazy val takeInput: Expression =
    if (trackEmpty) Or(Not(hasRow), before(values, best)) else before(values, best)

  override lazy val updateExpressions: Seq[Expression] =
    best.zip(values).map { case (b, v) => If(takeInput, v, b) } ++
      (if (trackEmpty) Seq(Or(takeInput, hasRow)) else Nil)

  private lazy val takeRight: Expression = {
    val rightBefore = before(best.map(_.right), best.map(_.left))
    if (trackEmpty) And(hasRow.right, Or(Not(hasRow.left), rightBefore)) else rightBefore
  }

  override lazy val mergeExpressions: Seq[Expression] =
    best.map(b => If(takeRight, b.right, b.left)) ++
      (if (trackEmpty) Seq(Or(hasRow.left, hasRow.right)) else Nil)

  override lazy val updateReplaceCondition: Expression = takeInput

  override lazy val updateReplaceExpressions: Seq[Expression] =
    values ++ (if (trackEmpty) Seq(Literal(true)) else Nil)

  override lazy val mergeReplaceCondition: Expression = takeRight

  override lazy val mergeReplaceExpressions: Seq[Expression] =
    best.map(_.right) ++ (if (trackEmpty) Seq(Literal(true)) else Nil)

  override lazy val evaluateExpression: Expression = CreateNamedStruct(
    best.take(numOutput).zipWithIndex.flatMap { case (b, i) => Seq(Literal(s"c$i"), b) })

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): TopOne =
    copy(values = newChildren)
}
