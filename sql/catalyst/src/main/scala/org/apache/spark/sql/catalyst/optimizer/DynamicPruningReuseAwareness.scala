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

import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.catalyst.expressions.{DynamicPruningSubquery, PredicateHelper}
import org.apache.spark.sql.catalyst.planning.ExtractSingleColumnNullAwareAntiJoin
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Join, LogicalPlan}

/**
 * Finds the join sides whose broadcast a dynamic partition pruning (DPP) filter may reuse, so a
 * rule that can reshape a join's build side (e.g. wrapping it in a different operator) can leave
 * such a side alone.
 *
 * `PlanDynamicPruningFilters` / `PlanAdaptiveDynamicPruningFilters` only reuse a broadcast whose
 * build side has the exact same result as the `DynamicPruningSubquery`'s own build plan -- a
 * snapshot `PartitionPruning` captured when it ran, long before most optimizer rules. Reshaping
 * the actual build side after that makes the two diverge, silently turning the filter into `true`
 * (no pruning) at planning time instead of failing loudly.
 *
 * Shared with [[InjectRuntimeFilter]], which protects the same broadcasts from its own bloom
 * filters, so both stay in sync if the matching logic changes.
 */
trait DynamicPruningReuseAwareness extends JoinSelectionHelper with PredicateHelper
  with SQLConfHelper {

  // `plan` without the DPP filters on top of it that `drop` picks, by default all of them.
  protected def withoutDppFilters(
      plan: LogicalPlan,
      drop: DynamicPruningSubquery => Boolean = _ => true): LogicalPlan = plan match {
    case f @ Filter(dpp: DynamicPruningSubquery, child) =>
      val newChild = withoutDppFilters(child, drop)
      if (drop(dpp)) newChild else f.withNewChildren(Seq(newChild))
    case _ => plan
  }

  // The plans whose broadcast a DPP filter may reuse: its build plan, and for an `onlyInBroadcast`
  // filter, the source plan of its broadcast value projection.
  protected def dppReusablePlans(dpp: DynamicPruningSubquery): Seq[LogicalPlan] =
    dpp.buildQuery +: dpp.usableBroadcastValueProjection.filter(_ => dpp.onlyInBroadcast)
      .map(_.sourcePlan).toSeq

  // The join sides, anywhere in `plan`, that a broadcast hash join could broadcast.
  protected def broadcastablePlans(plan: LogicalPlan): Seq[LogicalPlan] = plan.flatMap {
    // AQE plans a DPP filter as `true` even if a null-aware anti join broadcasts its build plan.
    // Without AQE, physical planning keeps such a filter, though the filter builds its own
    // broadcast.
    case ExtractSingleColumnNullAwareAntiJoin(_, _) if conf.adaptiveExecutionEnabled => Nil
    case join: Join =>
      getBroadcastHashJoinBuildSide(join, conf).map {
        case BuildLeft => withoutDppFilters(join.left)
        case BuildRight => withoutDppFilters(join.right)
      }
    case _ => Nil
  }

  /**
   * Canonicalized join sides, anywhere in `plan`, whose broadcast a DPP filter anywhere in `plan`
   * may reuse. A rule that can wrap or otherwise reshape a join's build side should leave every
   * side in this set unwrapped.
   */
  protected def dppProtectedBroadcastSides(plan: LogicalPlan): Set[LogicalPlan] = {
    // Physical planning reuses a broadcast only with exchange reuse on; without it, a DPP filter
    // always degrades to `true` regardless of the build side's shape, so there is nothing to
    // protect.
    if (!conf.exchangeReuseEnabled) {
      return Set.empty
    }
    val dppPlans = plan.flatMap {
      case Filter(condition, _) =>
        splitConjunctivePredicates(condition).collect { case dpp: DynamicPruningSubquery => dpp }
      case _ => Nil
    }.flatMap(dppReusablePlans)
    if (dppPlans.isEmpty) {
      Set.empty
    } else {
      broadcastablePlans(plan).filter(b => dppPlans.exists(_.sameResult(b)))
        .map(_.canonicalized).toSet
    }
  }
}
