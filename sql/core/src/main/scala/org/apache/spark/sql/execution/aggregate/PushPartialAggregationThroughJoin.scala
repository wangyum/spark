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

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Count, Sum}
import org.apache.spark.sql.catalyst.optimizer.{JoinSelectionHelper, NormalizeFloatingNumbers}
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.{AggregateEstimation, EstimationUtils}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.CurrentOrigin
import org.apache.spark.sql.catalyst.trees.TreePattern.{AGGREGATE, DYNAMIC_PRUNING_SUBQUERY, JOIN, PLAN_EXPRESSION}
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.types.{IntegralType, LongType, UserDefinedType}

/**
 * A partition-local count of identical input rows. The count is part of the logical output so
 * AQE can replace an exchange over this node with a query stage of the same schema.
 */
private[sql] case class PartialCount(child: LogicalPlan, count: Attribute) extends UnaryNode {
  override def output: Seq[Attribute] = child.output :+ count
  override def producedAttributes: AttributeSet = AttributeSet(count)
  override def maxRows: Option[Long] = child.maxRows
  override def maxRowsPerPartition: Option[Long] = child.maxRowsPerPartition

  override def stats: Statistics = {
    // Partitions can contain disjoint keys or bypass aggregation. Estimate no row reduction.
    val input = child.stats
    val rowSize = EstimationUtils.getSizePerRow(child.output)
    input.copy(
      sizeInBytes = input.sizeInBytes * (rowSize + LongType.defaultSize) / rowSize,
      isRuntime = false)
  }

  override protected def withNewChildInternal(newChild: LogicalPlan): PartialCount =
    copy(child = newChild)
}

/**
 * Collapses identical rows on one side of an inner equi-join. Joining a row with count n
 * represents n copies of each resulting row. COUNT and integral SUM consume that multiplicity
 * above the join. Only the side opposite the SUM arguments can be counted.
 */
object PushPartialAggregationThroughJoin extends Rule[LogicalPlan] with JoinSelectionHelper {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.pushPartialAggregationThroughJoinEnabled || !conf.useHashAggregation ||
        plan.isStreaming || plan.isInstanceOf[Subquery] ||
        plan.containsPattern(DYNAMIC_PRUNING_SUBQUERY)) {
      // A rewritten build plan would no longer match DPP's separately planned broadcast.
      return plan
    }

    plan.transformUpWithSubqueriesAndPruning(_.containsAllPatterns(AGGREGATE, JOIN)) {
      case a @ Aggregate(_, _, j: Join, _) => rewrite(a, j, None).getOrElse(a)
      case a @ Aggregate(_, _, p @ Project(_, j: Join), _) => rewrite(a, j, Some(p)).getOrElse(a)
    }
  }

  private def rewrite(a: Aggregate, join: Join, project: Option[Project]): Option[Aggregate] = {
    join match {
      case ExtractEquiJoinKeys(Inner, _, _, None, _, _, _, _) =>
      case _ => return None
    }
    if (!join.condition.forall(safeToRepeat) || !a.expressions.forall(safeToRepeat) ||
        !project.forall(_.projectList.forall(_.isInstanceOf[Attribute])) ||
        join.children.exists(_.isInstanceOf[PartialCount]) ||
        canPlanAsBroadcastHashJoin(join, conf)) {
      return None
    }

    val aggregates = a.aggregateExpressions.flatMap { result =>
      result.collect { case ae: AggregateExpression => ae }
    }
    if (aggregates.isEmpty || !aggregates.forall(supportsMultiplicity)) {
      return None
    }

    val sumInputs = AttributeSet(aggregates.map(_.aggregateFunction).collect { case s: Sum => s })
    val candidate = join.children.filter { child =>
      val keys = child.output.distinctBy(_.exprId)
      sumInputs.intersect(child.outputSet).isEmpty &&
        canGroupIdenticalRows(keys) && shouldReduce(Some(child), keys)
    }.minByOption(_.stats.sizeInBytes)
    candidate.map { child =>
      val count = AttributeReference("multiplicity", LongType, nullable = false)()
      val counted = PartialCount(child, count)
      val newJoin = if (child eq join.left) {
        join.copy(left = counted)
      } else {
        join.copy(right = counted)
      }
      val input = project.fold[LogicalPlan](newJoin) { p =>
        p.copy(projectList = p.projectList :+ count, child = newJoin)
      }
      val results = a.aggregateExpressions.map { e =>
        e.transformUp {
          case ae: AggregateExpression => applyMultiplicity(ae, count)
        }.asInstanceOf[NamedExpression]
      }
      a.copy(aggregateExpressions = results, child = input)
    }
  }

  private def safeToRepeat(e: Expression): Boolean =
    e.deterministic && !e.containsPattern(PLAN_EXPRESSION)

  private def supportsMultiplicity(ae: AggregateExpression): Boolean = ae match {
    case AggregateExpression(_: Count, Complete, false, _, _) => true
    case AggregateExpression(s: Sum, Complete, false, _, _) =>
      s.child.dataType.isInstanceOf[IntegralType] && s.evalContext.evalMode != EvalMode.TRY
    case _ => false
  }

  private def applyMultiplicity(ae: AggregateExpression, count: Attribute): Expression = {
    val function = ae.aggregateFunction
    val weighted = CurrentOrigin.withOrigin(function.origin) {
      function match {
        case s: Sum if s.evalContext.evalMode == EvalMode.ANSI =>
          SumWithMultiplicity(s.child, count, s.evalContext)
        case s: Sum =>
          val value = Cast(s.child, LongType, evalMode = EvalMode.LEGACY)
          s.copy(child = Multiply(value, count, s.evalContext))
        case c: Count =>
          val hasNull = c.children.filter(_.nullable).map(IsNull).reduceOption(Or)
          val value = hasNull.fold[Expression](count)(If(_, Literal(0L), count))
          Sum(value, NumericEvalContext.fromSQLConf(conf))
      }
    }
    weighted.copyTagsFrom(function)
    val result = ae.copy(aggregateFunction = weighted)
    result.copyTagsFrom(ae)
    function match {
      case _: Count => Coalesce(Seq(result, Literal(0L)))
      case _ => result
    }
  }

  private[aggregate] def canGroupIdenticalRows(keys: Seq[Attribute]): Boolean =
    keys.nonEmpty && keys.forall { key =>
      val dt = key.dataType
      RowOrdering.isOrderable(dt) && UnsafeRowUtils.isBinaryStable(dt) &&
        !NormalizeFloatingNumbers.needNormalize(dt) &&
        !dt.existsRecursively(_.isInstanceOf[UserDefinedType[_]])
    }

  private[aggregate] def shouldReduce(
      input: Option[LogicalPlan],
      keys: Seq[Attribute]): Boolean = {
    val ratio = conf.pushPartialAggregationThroughJoinMaxReductionRatio
    val matchingInput = input.filter(p => AttributeSet(keys).subsetOf(p.outputSet))
    val alreadyUnique = matchingInput.exists { p =>
      p.maxRows.exists(_ <= 1L) || p.distinctKeys.exists(_.subsetOf(ExpressionSet(keys))) ||
        p.stats.rowCount.exists { rows =>
          keys.exists { key =>
            p.stats.attributeStats.get(key).flatMap(_.distinctCount).exists(_ >= rows)
          }
        }
    }
    !alreadyUnique && (ratio == 1.0 || matchingInput.exists { p =>
      // Global group cardinality is a lower bound on the number of partition-local groups.
      val grouping = Aggregate(keys, keys, p)
      val estimatedRatio = for {
        rows <- p.stats.rowCount if rows > 0
        estimate <- AggregateEstimation.estimate(grouping)
        groups <- estimate.rowCount
      } yield BigDecimal(groups) / BigDecimal(rows)
      estimatedRatio.exists(_ <= BigDecimal(ratio))
    })
  }
}
