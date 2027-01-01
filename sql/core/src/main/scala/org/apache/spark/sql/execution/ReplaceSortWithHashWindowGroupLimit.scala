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
import org.apache.spark.sql.execution.window.{Final, FinalHash, Partial, PartialHash, WindowExecBase, WindowGroupLimitExec}

/**
 * Rewrites eligible sort-based [[WindowGroupLimitExec]] nodes (`RowNumber`, `limit = 1`,
 * non-empty deterministic `partitionSpec` with supported key types, deterministic `orderSpec`) to
 * hash-based [[PartialHash]] and [[FinalHash]] modes so `EnsureRequirements` omits the local
 * `SortExec`s when child output is not already ordered.
 *
 * Must run before [[org.apache.spark.sql.execution.exchange.EnsureRequirements]] so that:
 *  - `Partial` switches to `PartialHash` only when its child does not already satisfy
 *    `partitionSpec ++ orderSpec`.
 *  - `Final` switches to `FinalHash` only when no [[WindowExecBase]] sits directly above it
 *    (a kept `WindowExecBase` needs `partitionSpec ++ orderSpec` anyway, so sharing a sort-based
 *    `Final` avoids doing both hash and sort) and its child does not already satisfy both the
 *    required distribution and ordering.
 */
object ReplaceSortWithHashWindowGroupLimit extends Rule[SparkPlan] {

  override def apply(plan: SparkPlan): SparkPlan = {
    if (!conf.windowGroupLimitHashEnabled) {
      return plan
    }
    rewrite(plan, keepFinalSort = false)
  }

  private def isEligible(w: WindowGroupLimitExec): Boolean = {
    w.rankLikeFunction.isInstanceOf[RowNumber] &&
      w.limit >= 1 &&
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
      val requiredOrdering = w.partitionSpec.map(SortOrder(_, Ascending)) ++ w.orderSpec
      w.mode match {
        case Partial
            if !SortOrder.orderingSatisfies(newChild.outputOrdering, requiredOrdering) =>
          w.copy(mode = PartialHash, child = newChild)
        case Final
            if !keepFinalSort &&
              !(newChild.outputPartitioning.satisfies(w.requiredChildDistribution.head) &&
                SortOrder.orderingSatisfies(newChild.outputOrdering, requiredOrdering)) =>
          w.copy(mode = FinalHash, child = newChild)
        case _ =>
          w.withNewChildren(Seq(newChild))
      }

    case other =>
      other.mapChildren(rewrite(_, keepFinalSort = false))
  }
}
