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

import scala.collection.mutable

import org.apache.spark.sql.catalyst.expressions.{ExpressionSet, RowOrdering}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Partial, SplittableAggregate}
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical.Aggregate
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.EXCHANGE
import org.apache.spark.sql.execution._
import org.apache.spark.sql.execution.adaptive.{AQEShuffleReadExec, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.exchange.{ENSURE_REQUIREMENTS, ShuffleExchangeExec}
import org.apache.spark.sql.execution.joins._
import org.apache.spark.sql.execution.streaming.operators.stateful.StatefulOperator

/**
 * Inserts map-side group-only [[HashAggregateExec]] deduplication directly below
 * `ENSURE_REQUIREMENTS` [[ShuffleExchangeExec]] nodes inside duplicate-agnostic join subtrees:
 *  - Right subtrees of `LeftSemi`, `LeftAnti`, and `ExistenceJoin` joins.
 *  - Join subtrees beneath group-only (`DISTINCT`), single/multi-`DISTINCT`, or idempotent-only
 *    (`MIN`/`MAX`/`FIRST`/`LAST`/`BIT_AND`/`BIT_OR`) aggregations.
 *
 * Running at the physical planning layer right after `EnsureRequirements` gives exact visibility
 * into real shuffle boundaries (automatically skipping broadcast, bucketed, storage-partitioned,
 * and co-partitioned joins, never touching DPP broadcasts, preserving `ReuseExchange`, stacking
 * across multi-level expanding joins, and keeping output schemas 100% unchanged for AQE
 * `LogicalQueryStage` compatibility).
 */
object InsertPartialDeduplication extends Rule[SparkPlan] {

  override def apply(plan: SparkPlan): SparkPlan = {
    if (!conf.pushPartialAggregationThroughJoinEnabled ||
        !conf.useHashAggregation ||
        !plan.containsPattern(EXCHANGE) ||
        plan.exists(p => p.logicalLink.exists(_.isStreaming) ||
          p.isInstanceOf[StatefulOperator])) {
      return plan
    }

    val nonDedupExchanges = collectNonDedupExchanges(plan)
    rewrite(plan, dupAgnostic = false, belowJoin = false, nonDedupExchanges)
  }

  private def isSupportedJoin(j: BaseJoinExec): Boolean = j match {
    case _: SortMergeJoinExec | _: ShuffledHashJoinExec | _: BroadcastHashJoinExec |
         _: BroadcastNestedLoopJoinExec | _: BroadcastRangeJoinExec |
         _: CartesianProductExec =>
      j.leftKeys.forall(_.deterministic) &&
        j.rightKeys.forall(_.deterministic) &&
        j.condition.forall(_.deterministic)
    case _ => false
  }

  private def isDuplicateAgnosticAgg(agg: BaseAggregateExec): Boolean = {
    !agg.isStreaming &&
      agg.groupingExpressions.forall(_.deterministic) &&
      agg.aggregateExpressions.forall(_.deterministic) &&
      (agg.aggregateExpressions.isEmpty ||
        agg.aggregateExpressions.forall {
          case AggregateExpression(fn: SplittableAggregate, mode, _, _, _) =>
            (mode == Partial || mode == Complete) && !fn.needsMultiplicity
          case _ => false
        })
  }

  private def childContexts(
      p: SparkPlan,
      dupAgnostic: Boolean,
      belowJoin: Boolean): Seq[(Boolean, Boolean)] = p match {
    case j: BaseJoinExec if isSupportedJoin(j) =>
      j.joinType match {
        case LeftSemi | LeftAnti | _: ExistenceJoin =>
          Seq((dupAgnostic, dupAgnostic), (true, true))
        case LeftSingle =>
          // Deduplicating the right side of LeftSingle could hide SCALAR_SUBQUERY_TOO_MANY_ROWS.
          Seq((dupAgnostic, dupAgnostic), (false, false))
        case Inner | Cross | LeftOuter | RightOuter | FullOuter =>
          Seq((dupAgnostic, dupAgnostic), (dupAgnostic, dupAgnostic))
        case _ =>
          Seq((false, false), (false, false))
      }
    case agg: BaseAggregateExec =>
      Seq((isDuplicateAgnosticAgg(agg), false))
    case pr: ProjectExec if pr.projectList.forall(_.deterministic) =>
      Seq((dupAgnostic, belowJoin))
    case f: FilterExec if f.condition.deterministic =>
      Seq((dupAgnostic, belowJoin))
    case _: SortExec | _: ShuffleExchangeExec | _: AQEShuffleReadExec =>
      Seq((dupAgnostic, belowJoin))
    case e: ExpandExec if e.projections.forall(_.forall(_.deterministic)) =>
      Seq((dupAgnostic, belowJoin))
    case u: UnionExec =>
      Seq.fill(u.children.length)((dupAgnostic, belowJoin))
    case other =>
      Seq.fill(other.children.length)((false, false))
  }

  /**
   * Collects canonicalized `ENSURE_REQUIREMENTS` shuffle exchanges (and already-materialized AQE
   * `ShuffleQueryStageExec` stages) that appear outside a duplicate-agnostic below-join context
   * anywhere in `plan` (including prepared subqueries). Skipping those exchanges preserves
   * `ReuseExchangeAndSubquery` and AQE `stageCache` reuse when a shuffle is shared between
   * duplicate-agnostic and non-dedup consumers.
   */
  private def collectNonDedupExchanges(root: SparkPlan): Set[SparkPlan] = {
    val nonDedup = mutable.HashSet.empty[SparkPlan]
    val visitedSubqueries = mutable.HashSet.empty[SparkPlan]

    def scan(p: SparkPlan, dupAgnostic: Boolean, belowJoin: Boolean): Unit = {
      p.subqueries.foreach { sub =>
        if (visitedSubqueries.add(sub)) {
          scan(sub, dupAgnostic = false, belowJoin = false)
        }
      }
      p match {
        case q: ShuffleQueryStageExec =>
          if (!(dupAgnostic && belowJoin)) {
            nonDedup += q.canonicalized
          }
        case s: ShuffleExchangeExec =>
          if (s.shuffleOrigin == ENSURE_REQUIREMENTS && !(dupAgnostic && belowJoin)) {
            nonDedup += s.canonicalized
          }
          scan(s.child, dupAgnostic, belowJoin)
        case other =>
          other.children.zip(childContexts(other, dupAgnostic, belowJoin)).foreach {
            case (child, (cDup, cJoin)) => scan(child, cDup, cJoin)
          }
      }
    }

    scan(root, dupAgnostic = false, belowJoin = false)
    nonDedup.toSet
  }

  private def rewrite(
      plan: SparkPlan,
      dupAgnostic: Boolean,
      belowJoin: Boolean,
      nonDedupExchanges: Set[SparkPlan]): SparkPlan = plan match {
    case _: ShuffleQueryStageExec | _: AQEShuffleReadExec =>
      plan
    case s: ShuffleExchangeExec =>
      val newChild = rewrite(s.child, dupAgnostic, belowJoin, nonDedupExchanges)
      val maybeDeduped = if (dupAgnostic && belowJoin &&
          s.shuffleOrigin == ENSURE_REQUIREMENTS &&
          !nonDedupExchanges.contains(s.canonicalized)) {
        tryWrapWithDedup(s.child, newChild)
      } else {
        newChild
      }
      if (maybeDeduped ne s.child) s.withNewChildren(Seq(maybeDeduped)) else s
    case other =>
      val contexts = childContexts(other, dupAgnostic, belowJoin)
      val newChildren = other.children.zip(contexts).map {
        case (child, (cDup, cJoin)) => rewrite(child, cDup, cJoin, nonDedupExchanges)
      }
      if (newChildren.zip(other.children).exists { case (n, o) => n ne o }) {
        other.withNewChildren(newChildren)
      } else {
        other
      }
  }

  private def tryWrapWithDedup(origChild: SparkPlan, newChild: SparkPlan): SparkPlan = {
    if (newChild.isInstanceOf[BaseAggregateExec]) {
      return newChild
    }
    val output = newChild.output
    val groupingAttrs = output.distinctBy(_.exprId)
    val safeToDeduplicate = groupingAttrs.nonEmpty &&
      groupingAttrs.forall { a =>
        JoinPushdownGuard.hasExactKeyRepresentation(a.dataType) &&
          RowOrdering.isOrderable(a.dataType)
      } &&
      Aggregate.supportsHashAggregate(Nil, groupingAttrs)
    if (!safeToDeduplicate) {
      return newChild
    }
    val profitable = origChild.logicalLink.forall { lp =>
      JoinPushdownGuard.shouldPush(
        lp,
        ExpressionSet(groupingAttrs),
        isTopShuffleLevel = true,
        allowNoStatsPush = true,
        conf)
    }
    if (!profitable) {
      return newChild
    }
    HashAggregateExec(
      requiredChildDistributionExpressions = None,
      isStreaming = false,
      numShufflePartitions = None,
      groupingExpressions = groupingAttrs,
      aggregateExpressions = Nil,
      aggregateAttributes = Nil,
      initialInputBufferOffset = 0,
      resultExpressions = output,
      child = newChild)
  }
}
