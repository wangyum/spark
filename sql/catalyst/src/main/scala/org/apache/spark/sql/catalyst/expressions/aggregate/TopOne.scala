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
 * Returns `row` of the first input row of a group in the sort order given by `orderKeys`,
 * `ascending` and `nullsFirst`, i.e. the row that `row_number() OVER (PARTITION BY group ORDER BY
 * orderKeys)` numbers 1. Rows that tie on all order keys are picked arbitrarily.
 *
 * It is an internal function, produced by `RewriteWindowTopOneToAggregate`.
 *
 * The aggregation buffer holds the current best order keys, one slot each, the best `row` and a
 * flag telling whether any row has been seen.
 */
case class TopOne(
    row: Expression,
    orderKeys: Seq[Expression],
    ascending: Seq[Boolean],
    nullsFirst: Seq[Boolean])
  extends ReplacingBufferAggregate {
  require(orderKeys.nonEmpty && orderKeys.length == ascending.length &&
    orderKeys.length == nullsFirst.length)

  override def children: Seq[Expression] = row +: orderKeys

  override def nullable: Boolean = true

  override def dataType: DataType = row.dataType

  override def prettyName: String = "top_one"

  override def checkInputDataTypes(): TypeCheckResult = {
    orderKeys.iterator.map(k => TypeUtils.checkForOrderingExpr(k.dataType, prettyName))
      .find(_.isFailure).getOrElse(TypeCheckResult.TypeCheckSuccess)
  }

  private lazy val bestKeys = orderKeys.zipWithIndex.map { case (k, i) =>
    AttributeReference(s"bestKey$i", k.dataType)()
  }
  private lazy val bestRow = AttributeReference("bestRow", row.dataType)()
  private lazy val hasRow = AttributeReference("hasRow", BooleanType, nullable = false)()

  override lazy val aggBufferAttributes: Seq[AttributeReference] =
    bestKeys ++ Seq(bestRow, hasRow)

  override lazy val initialValues: Seq[Expression] =
    bestKeys.map(k => Literal.create(null, k.dataType)) ++
      Seq(Literal.create(null, row.dataType), Literal(false))

  /** Whether the key vector `a` sorts strictly before the key vector `b`. */
  private def before(a: Seq[Expression], b: Seq[Expression]): Expression = {
    def lt(i: Int): Expression = {
      val cmp = if (ascending(i)) LessThan(a(i), b(i)) else GreaterThan(a(i), b(i))
      if (nullsFirst(i)) {
        Or(And(IsNull(a(i)), IsNotNull(b(i))), And(And(IsNotNull(a(i)), IsNotNull(b(i))), cmp))
      } else {
        Or(And(IsNotNull(a(i)), IsNull(b(i))), And(And(IsNotNull(a(i)), IsNotNull(b(i))), cmp))
      }
    }
    (orderKeys.indices.reverse).foldLeft[Expression](Literal(false)) { (rest, i) =>
      if (i == orderKeys.length - 1) lt(i) else Or(lt(i), And(EqualNullSafe(a(i), b(i)), rest))
    }
  }

  private lazy val takeInput: Expression =
    Or(Not(hasRow), before(orderKeys, bestKeys))

  override lazy val updateExpressions: Seq[Expression] =
    bestKeys.zip(orderKeys).map { case (b, k) => If(takeInput, k, b) } ++
      Seq(If(takeInput, row, bestRow), Or(takeInput, hasRow))

  private lazy val rightKeys = bestKeys.map(_.right)
  private lazy val leftKeys = bestKeys.map(_.left)
  private lazy val takeRight: Expression =
    And(hasRow.right, Or(Not(hasRow.left), before(rightKeys, leftKeys)))

  override lazy val mergeExpressions: Seq[Expression] =
    bestKeys.map(b => If(takeRight, b.right, b.left)) ++
      Seq(If(takeRight, bestRow.right, bestRow.left), Or(hasRow.left, hasRow.right))

  override lazy val updateReplaceCondition: Expression = takeInput

  override lazy val updateReplaceExpressions: Seq[Expression] =
    orderKeys ++ Seq(row, Literal(true))

  override lazy val mergeReplaceCondition: Expression = takeRight

  override lazy val mergeReplaceExpressions: Seq[Expression] =
    rightKeys ++ Seq(bestRow.right, Literal(true))

  override lazy val evaluateExpression: Expression = bestRow

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): TopOne =
    copy(row = newChildren.head, orderKeys = newChildren.tail)
}
