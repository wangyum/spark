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

import org.apache.spark.sql.catalyst.expressions.{ExpressionSet, RowOrdering}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.optimizer.JoinPushdownGuard._
import org.apache.spark.sql.catalyst.plans.LeftSemiOrAnti
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{AGGREGATE, JOIN, LEFT_SEMI_OR_ANTI_JOIN}
import org.apache.spark.sql.catalyst.trees.TreePatternBits

/**
 * Recursive group-only map-side [[PartialAggregate]] deduplication beneath duplicate-agnostic
 * join inputs:
 *  - Right subtrees of non-broadcast `LeftSemi` / `LeftAnti` joins.
 *  - Children of joins feeding `DISTINCT` or all-`DISTINCT` aggregates (including outer, cross,
 *    and non-equi joins not handled by [[PushPartialAggregationThroughJoin]]).
 *
 * Emits zero buffer columns (no shuffle row widening) and shares DPP/broadcast safety and
 * shuffle-boundary gating via [[JoinPushdownGuard]].
 */
object PushPartialDeduplicationThroughJoin extends Rule[LogicalPlan] {

  private val targetPattern: TreePatternBits => Boolean = p =>
    p.containsPattern(LEFT_SEMI_OR_ANTI_JOIN) || p.containsAllPatterns(AGGREGATE, JOIN)

  def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.pushPartialAggregationThroughJoinEnabled ||
        !conf.useHashAggregation ||
        plan.isInstanceOf[Subquery] ||
        !targetPattern(plan)) {
      return plan
    }

    val guard = SafetyGuard(plan, conf)
    guard.traverse(plan, targetPattern) {
      case j @ Join(_, right, LeftSemiOrAnti(_), cond, _)
          if !j.isStreaming &&
            cond.forall(_.deterministic) &&
            getQualifiedBroadcastBuildSide(j, conf).isEmpty =>
        val newRight = deduplicate(right, shuffleDepth = 1, canStopHere = true, guard)
        guard.safeRebuildJoin(j, None, newRight) { (_, r) =>
          val newJoin = j.copy(right = r.getOrElse(right))
          (newJoin, newJoin)
        }.getOrElse(j)

      case agg @ Aggregate(_, _, JoinWithOptionalProject(projOpt, j), _)
          if !agg.isStreaming &&
            !hasDirectPartialAggregate(j) &&
            isAllDistinct(agg) &&
            hasDeeperShuffle(j, conf, duplicateAgnostic = true) &&
            j.condition.forall(_.deterministic) &&
            agg.groupingExpressions.forall(_.deterministic) &&
            agg.aggregateExpressions.forall(_.deterministic) &&
            projOpt.forall(_.forall(_.deterministic)) =>
        deduplicateJoinChildren(j, shuffleDepth = 0, guard).map { newJoin =>
          agg.copy(child = projOpt.map(Project(_, newJoin)).getOrElse(newJoin))
        }.getOrElse(agg)
    }
  }

  private def isAllDistinct(agg: Aggregate): Boolean =
    !agg.aggregateExpressions.exists(_.exists {
      case ae: AggregateExpression => !ae.isDistinct
      case _ => false
    })

  private def deduplicate(
      plan: LogicalPlan,
      shuffleDepth: Int,
      canStopHere: Boolean,
      guard: SafetyGuard): Option[LogicalPlan] = {
    if (plan.isStreaming || guard.isProtected(plan) || hasDirectPartialAggregate(plan)) {
      return None
    }
    val descended = plan match {
      case JoinWithOptionalProject(projOpt, j)
          if projOpt.forall(_.forall(_.deterministic)) &&
            j.condition.forall(_.deterministic) =>
        deduplicateJoinChildren(j, shuffleDepth, guard).map { newJoin =>
          projOpt.map(Project(_, newJoin)).getOrElse(newJoin)
        }
      case _ => None
    }
    descended.orElse(
      Option.when(canStopHere)(
        tryDeduplicateNode(plan, isTopLevel = shuffleDepth == 1)).flatten)
  }

  private def deduplicateJoinChildren(
      join: Join,
      shuffleDepth: Int,
      guard: SafetyGuard): Option[Join] = {
    val isBoundary = isShuffleBoundary(join, conf)
    val (allowLeft, allowRight) =
      allowedSides(join, isBoundary, conf, duplicateAgnostic = true)
    if (!allowLeft && !allowRight) {
      return None
    }
    val nextDepth = if (isBoundary) shuffleDepth + 1 else shuffleDepth
    val newLeft = Option.when(allowLeft)(
      deduplicate(join.left, nextDepth, canStopHere = isBoundary, guard)).flatten
    val newRight = Option.when(allowRight)(
      deduplicate(join.right, nextDepth, canStopHere = isBoundary, guard)).flatten
    guard.safeRebuildJoin(join, newLeft, newRight) { (l, r) =>
      val newJoin = join.copy(left = l.getOrElse(join.left), right = r.getOrElse(join.right))
      (newJoin, newJoin)
    }
  }

  private def tryDeduplicateNode(
      plan: LogicalPlan,
      isTopLevel: Boolean): Option[PartialAggregate] = {
    val output = plan.output.distinctBy(_.exprId)
    val safeToDeduplicate = output.nonEmpty && output.forall { a =>
      hasExactKeyRepresentation(a.dataType) && RowOrdering.isOrderable(a.dataType)
    }
    Option.when(safeToDeduplicate &&
        shouldPush(plan, ExpressionSet(output), isTopShuffleLevel = isTopLevel,
          allowNoStatsPush = true, conf)) {
      PartialAggregate(output, Nil, Nil, plan)
    }
  }
}
