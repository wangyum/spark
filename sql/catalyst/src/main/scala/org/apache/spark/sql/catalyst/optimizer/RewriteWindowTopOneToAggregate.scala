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

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, TopOne}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, LogicalPlan, Project, Window}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{FILTER, WINDOW}
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.types.{DataType, DoubleType, FloatType}

/**
 * Rewrites the first row of every group, picked with `row_number()`, into an aggregation:
 * {{{
 *   SELECT * FROM (
 *     SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY a DESC) AS rn FROM t
 *   ) WHERE rn = 1
 * }}}
 * becomes `Project(restore the columns, rn = 1, Aggregate(k, top_one(struct(cols), a DESC)))`, so
 * that both the partial and the final stage reduce rows with a hash map and the sort of the
 * window disappears. The `Window` must carry a single `row_number()` and the filter must be
 * satisfied by `rn = 1` only. The window may be wrapped by a `Project`.
 */
object RewriteWindowTopOneToAggregate extends Rule[LogicalPlan] with PredicateHelper {

  /** Whether the predicate holds for `attr = 1`; None if it is not a recognised limit shape. */
  private def holdsForOne(p: Expression, attr: Attribute): Option[Boolean] = {
    def isAttr(e: Expression): Boolean = e.semanticEquals(attr)
    p match {
      case EqualTo(IntegerLiteral(v), e) if isAttr(e) => Some(v == 1)
      case EqualTo(e, IntegerLiteral(v)) if isAttr(e) => Some(v == 1)
      case LessThan(e, IntegerLiteral(v)) if isAttr(e) => Some(v > 1)
      case GreaterThan(IntegerLiteral(v), e) if isAttr(e) => Some(v > 1)
      case LessThanOrEqual(e, IntegerLiteral(v)) if isAttr(e) => Some(v >= 1)
      case GreaterThanOrEqual(IntegerLiteral(v), e) if isAttr(e) => Some(v >= 1)
      case _ => None
    }
  }

  private object TopOneWindow {
    /** Returns the row_number attribute, if the window has exactly the supported shape. */
    def unapply(w: Window): Option[Attribute] = w match {
      case Window(Seq(alias @ Alias(WindowExpression(RowNumber(), spec), _)),
          partitionSpec, orderSpec, _, _)
        if partitionSpec.nonEmpty && orderSpec.nonEmpty &&
          spec.frameSpecification.isInstanceOf[SpecifiedWindowFrame] &&
          partitionSpec.forall(_.deterministic) && orderSpec.forall(_.deterministic) &&
          orderSpec.forall(o => RowOrdering.isOrderable(o.dataType)) &&
          RowOrdering.isOrderable(w.child.schema) => Some(alias.toAttribute)
      case _ => None
    }
  }

  /** Splits the filter into the conjuncts left to keep, None if `rn = 1` is not what it asks. */
  private def remainingConjuncts(condition: Expression, rn: Attribute): Option[Seq[Expression]] = {
    val conjuncts = splitConjunctivePredicates(condition)
    val (onRn, others) = conjuncts.partition(_.references.contains(rn))
    val verdicts = onRn.map(holdsForOne(_, rn))
    val exactlyOne = onRn.exists {
      case EqualTo(IntegerLiteral(1), _) | EqualTo(_, IntegerLiteral(1)) |
           LessThan(_, IntegerLiteral(2)) | GreaterThan(IntegerLiteral(2), _) |
           LessThanOrEqual(_, IntegerLiteral(1)) | GreaterThanOrEqual(IntegerLiteral(1), _) => true
      case _ => false
    }
    if (onRn.nonEmpty && exactlyOne && verdicts.forall(_.contains(true)) &&
        others.forall(!_.references.contains(rn))) {
      Some(others)
    } else {
      None
    }
  }

  /**
   * Whether the value of a column that is a grouping key can be read back from the grouping key:
   * the key is the value itself, unless it is normalised (floating point) or collated.
   */
  private def exactInGroupingKey(dataType: DataType): Boolean = {
    UnsafeRowUtils.isBinaryStable(dataType) && !dataType.existsRecursively {
      case _: FloatType | _: DoubleType => true
      case _ => false
    }
  }

  /** The aggregation that outputs the same attributes as the window, with `rn` set to 1. */
  private def toAggregate(window: Window, rn: Attribute): Option[LogicalPlan] = {
    val child = window.child
    // Columns that are grouping keys come out of the grouping key, the others from the buffer.
    val fromKey = child.output.filter { a =>
      exactInGroupingKey(a.dataType) && window.partitionSpec.exists(_.semanticEquals(a))
    }
    val payload = child.output.filterNot(a => fromKey.exists(_.exprId == a.exprId))
    if (payload.isEmpty) return None
    // The order keys are columns of the payload where they can, other expressions are appended.
    val extras = scala.collection.mutable.ArrayBuffer.empty[Expression]
    val orderOrdinals = window.orderSpec.map { o =>
      val idx = payload.indexWhere(_.semanticEquals(o.child))
      if (idx >= 0) {
        idx
      } else {
        val e = extras.indexWhere(_.semanticEquals(o.child))
        payload.length + (if (e >= 0) e else { extras += o.child; extras.length - 1 })
      }
    }
    val topOne = TopOne(
      payload ++ extras,
      orderOrdinals,
      window.orderSpec.map(_.isAscending),
      window.orderSpec.map(_.nullOrdering == NullsFirst),
      payload.length)
    val payloadAlias = Alias(AggregateExpression(topOne, Complete, isDistinct = false),
      "top_one_row")()
    val aggregate = Aggregate(window.partitionSpec, fromKey :+ payloadAlias, child)
    val restored = window.output.map {
      case a if a.exprId == rn.exprId =>
        Alias(Literal(1), a.name)(a.exprId, a.qualifier, Some(a.metadata))
      case a if fromKey.exists(_.exprId == a.exprId) => a
      case a =>
        val ordinal = payload.indexWhere(_.exprId == a.exprId)
        val field = GetStructField(payloadAlias.toAttribute, ordinal)
        Alias(if (a.nullable) field else KnownNotNull(field), a.name)(
          a.exprId, a.qualifier, Some(a.metadata))
    }
    Some(Project(restored, aggregate))
  }

  private def rewrite(filter: Filter, window: Window, rn: Attribute)(
      wrap: LogicalPlan => LogicalPlan): LogicalPlan = {
    remainingConjuncts(filter.condition, rn).flatMap { others =>
      toAggregate(window, rn).map { aggregate =>
        val rewritten = wrap(aggregate)
        if (others.isEmpty) rewritten else Filter(others.reduce(And), rewritten)
      }
    }.getOrElse(filter)
  }

  def apply(plan: LogicalPlan): LogicalPlan = {
    // The aggregation needs a hash aggregate to be faster than the window, and streaming plans
    // keep their window.
    if (!conf.windowTopOneToAggregateEnabled || !conf.useHashAggregation || plan.isStreaming) {
      return plan
    }

    plan.transformWithPruning(_.containsAllPatterns(FILTER, WINDOW), ruleId) {
      case filter @ Filter(_, window @ TopOneWindow(rn)) =>
        rewrite(filter, window, rn)(identity)
      case filter @ Filter(_, project @ Project(_, window @ TopOneWindow(rn)))
          if project.projectList.forall(_.deterministic) =>
        rewrite(filter, window, rn)(p => project.withNewChildren(Seq(p)))
    }
  }
}
