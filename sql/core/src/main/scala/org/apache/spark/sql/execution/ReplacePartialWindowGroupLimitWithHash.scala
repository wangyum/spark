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
import org.apache.spark.sql.execution.window.{Partial, PartialHash, WindowGroupLimitExec}

/**
 * Rewrites eligible sort-based [[Partial]] [[WindowGroupLimitExec]] nodes (`RowNumber`,
 * `limit = 1`, non-empty deterministic `partitionSpec` with supported key types, deterministic
 * `orderSpec`) to streaming hash-based [[PartialHash]] mode when the child does not already
 * satisfy the required ordering.
 *
 * Must run before [[org.apache.spark.sql.execution.exchange.EnsureRequirements]] so that:
 *  - `EnsureRequirements` observes `PartialHash.requiredChildOrdering == Seq(Nil)` and omits the
 *    map-side local `SortExec`.
 *  - Already-ordered children (e.g., ordered scans or `SortMergeJoinExec`) remain in `Partial`
 *    mode, preserving their ordering for `GroupPartitionsExec` k-way merge and downstream rules.
 *  - The mode choice is frozen in the immutable `WindowGroupLimitExec.mode` field before
 *    requirement planning and execution.
 */
object ReplacePartialWindowGroupLimitWithHash extends Rule[SparkPlan] {

  override def apply(plan: SparkPlan): SparkPlan = {
    if (!conf.windowGroupLimitHashPartialEnabled) {
      return plan
    }
    plan transformUp {
      case w @ WindowGroupLimitExec(
          partitionSpec, orderSpec, _: RowNumber, 1, Partial, child)
          if partitionSpec.nonEmpty &&
            partitionSpec.forall(_.deterministic) &&
            orderSpec.forall(_.deterministic) &&
            partitionSpec.forall(e => UnsafeRowKeyOperations.supportsDataType(e.dataType)) &&
            !SortOrder.orderingSatisfies(
              child.outputOrdering, partitionSpec.map(SortOrder(_, Ascending)) ++ orderSpec) =>
        w.copy(mode = PartialHash)
    }
  }
}
