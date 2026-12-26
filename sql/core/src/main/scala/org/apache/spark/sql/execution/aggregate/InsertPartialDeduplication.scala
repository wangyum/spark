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

import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.EXCHANGE
import org.apache.spark.sql.execution.{FilterExec, ProjectExec, SortExec, SparkPlan, UnionExec}
import org.apache.spark.sql.execution.adaptive.{AQEShuffleReadExec, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.exchange.{ENSURE_REQUIREMENTS, ReusedExchangeExec, ShuffleExchangeExec}
import org.apache.spark.sql.execution.joins._
import org.apache.spark.sql.execution.streaming.operators.stateful.StatefulOperator

/**
 * Removes local duplicates before a join shuffle when the consumer observes only membership.
 * The row schema is unchanged, so a materialized shuffle can still stand in for its logical input.
 */
object InsertPartialDeduplication extends Rule[SparkPlan] {

  override def apply(plan: SparkPlan): SparkPlan = {
    if (!conf.pushPartialAggregationThroughJoinEnabled || !conf.useHashAggregation ||
        !plan.containsPattern(EXCHANGE) ||
        plan.exists(p => p.logicalLink.exists(_.isStreaming) || p.isInstanceOf[StatefulOperator])) {
      return plan
    }

    val candidates = mutable.HashSet.empty[SparkPlan]
    val protectedShuffles = mutable.HashSet.empty[SparkPlan]

    def protectStage(stage: ShuffleQueryStageExec): Unit = {
      protectedShuffles += stage.canonicalized
      protectedShuffles += stage.plan.canonicalized
      protectedShuffles += stage.shuffle.canonicalized
    }

    def visit(p: SparkPlan, setInput: Boolean, belowJoin: Boolean): Unit = p match {
      case s: ShuffleExchangeExec if s.shuffleOrigin == ENSURE_REQUIREMENTS =>
        val keys = s.child.output.distinctBy(_.exprId)
        if (setInput && belowJoin && !alreadyDeduplicated(s.child) &&
            PushPartialAggregationThroughJoin.canGroupIdenticalRows(keys) &&
            PushPartialAggregationThroughJoin.shouldReduce(logicalInputOf(s.child), keys)) {
          candidates += s.canonicalized
        } else {
          protectedShuffles += s.canonicalized
        }
        visit(s.child, setInput, belowJoin)
      case r: ReusedExchangeExec =>
        protectedShuffles += r.child.canonicalized
      case stage: ShuffleQueryStageExec =>
        protectStage(stage)
      case r: AQEShuffleReadExec =>
        visit(r.child, setInput, belowJoin)
      case a: BaseAggregateExec if a.aggregateExpressions.isEmpty &&
          a.groupingExpressions.nonEmpty && a.expressions.forall(_.deterministic) =>
        visit(a.child, setInput = true, belowJoin = false)
      case j: BaseJoinExec if supportsSetInput(j) =>
        visit(j.left, setInput, belowJoin = true)
        visit(j.right, setInput || isRightSetInput(j.joinType), belowJoin = true)
      case u: UnionExec =>
        u.children.foreach(visit(_, setInput, belowJoin))
      case p: ProjectExec if p.projectList.forall(_.deterministic) =>
        visit(p.child, setInput, belowJoin)
      case f: FilterExec if f.condition.deterministic =>
        visit(f.child, setInput, belowJoin)
      case s: SortExec if s.sortOrder.forall(_.deterministic) =>
        visit(s.child, setInput, belowJoin)
      case other =>
        other.children.foreach(visit(_, setInput = false, belowJoin = false))
    }

    visit(plan, setInput = false, belowJoin = false)
    if (candidates.isEmpty) {
      return plan
    }
    // Rewriting only one consumer of a shared shuffle would lose exchange reuse.
    plan.subqueriesAll.foreach { subquery =>
      subquery.foreach {
        case s: ShuffleExchangeExec => protectedShuffles += s.canonicalized
        case r: ReusedExchangeExec => protectedShuffles += r.child.canonicalized
        case stage: ShuffleQueryStageExec => protectStage(stage)
        case _ =>
      }
    }
    candidates --= protectedShuffles

    plan.transformDownWithPruning(_.containsPattern(EXCHANGE)) {
      case s: ShuffleExchangeExec if candidates.contains(s.canonicalized) =>
        val output = s.child.output
        s.copy(child = HashAggregateExec(
          requiredChildDistributionExpressions = None,
          isStreaming = false,
          numShufflePartitions = None,
          groupingExpressions = output.distinctBy(_.exprId),
          aggregateExpressions = Nil,
          aggregateAttributes = Nil,
          initialInputBufferOffset = 0,
          resultExpressions = output,
          child = s.child))
    }
  }

  private def logicalInputOf(plan: SparkPlan): Option[LogicalPlan] = plan match {
    case r: AQEShuffleReadExec => r.logicalLink.orElse(r.child.logicalLink)
    case other => other.logicalLink
  }

  private def alreadyDeduplicated(plan: SparkPlan): Boolean = plan match {
    case _: BaseAggregateExec => true
    case ProjectExec(_, _: BaseAggregateExec) => true
    case _ => false
  }

  private def isRightSetInput(joinType: JoinType): Boolean = joinType match {
    case LeftSemi | LeftAnti | _: ExistenceJoin => true
    case _ => false
  }

  private def supportsSetInput(join: BaseJoinExec): Boolean = join match {
    case _: SortMergeJoinExec | _: ShuffledHashJoinExec | _: BroadcastHashJoinExec |
         _: BroadcastNestedLoopJoinExec | _: CartesianProductExec =>
      val supportedType = join.joinType match {
        case Inner | LeftOuter | RightOuter | FullOuter | Cross |
             LeftSemi | LeftAnti | _: ExistenceJoin => true
        case _ => false
      }
      supportedType && join.expressions.forall(_.deterministic)
    case _ => false
  }
}
