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

package org.apache.spark.sql.execution

import org.apache.spark.sql.catalyst.expressions.{Ascending, RowNumber, SortOrder}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.UnsafeRowKeyOperations
import org.apache.spark.sql.execution.window.{Final, FinalGrouped, FinalHash, Partial, PartialGrouped, PartialHash, WindowExecBase, WindowGroupLimitExec}

/**
 * Phase 1 (before [[org.apache.spark.sql.execution.exchange.EnsureRequirements]]):
 * Rewrites eligible [[WindowGroupLimitExec]] nodes (`RowNumber`, `limit >= 1`, non-empty
 * deterministic `partitionSpec` with supported key types, deterministic `orderSpec`) to
 * hash-based [[PartialHash]] / [[FinalHash]] modes so `EnsureRequirements` omits local `SortExec`s
 * and AQE rules such as `ConvertSortMergeJoinToShuffledHashJoin` are not constrained by grouping
 * sort requirements. Keeps `Final` sort-based when directly wrapped by a kept [[WindowExecBase]]
 * so both share one sort.
 *
 * Paired with [[ReplaceHashWithStreamingWindowGroupLimit]] (which runs after
 * `DisableUnnecessaryBucketedScan` and before `RemoveRedundantSorts`, mirroring
 * [[ReplaceHashWithSortAgg]]) to upgrade hash modes whose final child ordering already satisfies
 * `partitionSpec ++ orderSpec` or `partitionSpec` into streaming `Partial`/`Final` or O(K)-memory
 * `PartialGrouped`/`FinalGrouped`.
 */
object ReplaceSortWithHashWindowGroupLimit extends Rule[SparkPlan] {

  override def apply(plan: SparkPlan): SparkPlan = {
    if (!conf.windowGroupLimitHashEnabled) {
      return plan
    }
    rewrite(plan, keepFinalSort = false)
  }

  private[execution] val MAX_SUPPORTED_LIMIT: Int = 1000

  private def isEligible(w: WindowGroupLimitExec): Boolean = {
    w.rankLikeFunction.isInstanceOf[RowNumber] &&
      w.limit >= 1 &&
      w.limit <= MAX_SUPPORTED_LIMIT &&
      w.partitionSpec.nonEmpty &&
      w.partitionSpec.forall(_.deterministic) &&
      w.orderSpec.forall(_.deterministic) &&
      w.partitionSpec.forall(e => UnsafeRowKeyOperations.supportsDataType(e.dataType))
  }

  private def rewrite(plan: SparkPlan, keepFinalSort: Boolean): SparkPlan = plan match {
    case w: WindowExecBase =>
      w.mapChildren(rewrite(_, keepFinalSort = true))

    case w: WindowGroupLimitExec if isEligible(w) =>
      val newChild = rewrite(w.child, keepFinalSort = false)
      val targetMode = if (w.mode.isPartial) {
        PartialHash
      } else if (keepFinalSort) {
        Final
      } else {
        FinalHash
      }
      if (w.mode == targetMode) {
        w.withNewChildren(Seq(newChild))
      } else {
        w.copy(mode = targetMode, child = newChild)
      }

    case other =>
      other.mapChildren(rewrite(_, keepFinalSort = false))
  }
}

/**
 * Phase 2 (after `DisableUnnecessaryBucketedScan` and before `RemoveRedundantSorts`, mirroring
 * [[ReplaceHashWithSortAgg]]):
 * Upgrades [[PartialHash]] and [[FinalHash]] `WindowGroupLimitExec` nodes when their final child
 * output ordering already eliminates the need for a hash table:
 *  1. Child satisfies `partitionSpec ASC ++ orderSpec` -> streaming sort-based `Partial`/`Final`.
 *  2. Child groups `partitionSpec` contiguously in any direction/permutation (e.g. `RangeExec`,
 *     `SortMergeJoinExec`, `SortAggregateExec`, key-sorted scans) -> O(K)-memory streaming
 *     `PartialGrouped`/`FinalGrouped`.
 *  3. Otherwise -> keep `PartialHash`/`FinalHash`.
 */
object ReplaceHashWithStreamingWindowGroupLimit extends Rule[SparkPlan] {

  override def apply(plan: SparkPlan): SparkPlan = {
    if (!conf.windowGroupLimitHashEnabled) {
      return plan
    }
    plan.transformUp {
      case w: WindowGroupLimitExec if w.mode.isHash =>
        val childOrdering = w.child.outputOrdering
        val fullOrdering = w.partitionSpec.map(SortOrder(_, Ascending)) ++ w.orderSpec
        if (SortOrder.orderingSatisfies(childOrdering, fullOrdering)) {
          w.copy(mode = if (w.mode == PartialHash) Partial else Final)
        } else if (WindowGroupLimitExec.groupedPrefixOrdering(
            w.partitionSpec, childOrdering).isDefined) {
          w.copy(mode = if (w.mode == PartialHash) PartialGrouped else FinalGrouped)
        } else {
          w
        }
    }
  }
}
