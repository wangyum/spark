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

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.catalyst.expressions.{Left => _, Right => _, _}
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.optimizer.PushPartialDeduplication._
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.{AGGREGATE, JOIN, PLAN_EXPRESSION}
import org.apache.spark.sql.internal.SQLConf

/**
 * Single-pass N-way eager aggregation pushdown through contiguous inner equi-join trees beneath
 * an [[Aggregate]] whose aggregate functions all implement [[SplittableAggregate]]:
 *  - Recursively descends directly over Spark's `LogicalPlan` join tree (no shadow AST) to push
 *    map-side-only [[PartialAggregate]] operators as close to reducible leaf scans as possible,
 *    falling back to pushing an intermediate join subtree when joining drops a high-NDV key.
 *  - Relies on the **Locality Theorem of Multiplicity**: a pushed node `P` with column aggregates
 *    `A_col(P)` needs to emit `m_P = partial_count(1)` iff `totalMultAggs -- A_col(P)` is
 *    non-empty, completely independent of which other branches are pushed or rolled back.
 *    Zero-reference aggregates (e.g. `COUNT(*)`, `SUM(2.5BD)`, `MIN('abc')`) stay above the join
 *    and are scaled by all emitted multiplicities via [[SplittableAggregate.mergeScaled]].
 *  - Broadcast/DPP preservation failures roll back the offending build side locally at that `Join`
 *    without invalidating sibling multiplicities or requiring a global retry pass.
 *
 * Set-context duplicate-agnostic deduplication (`LeftSemi`/`LeftAnti` right subtrees and
 * all-`DISTINCT` join trees) is handled separately by [[PushPartialDeduplication]].
 */
object PushPartialAggregationThroughJoin extends Rule[LogicalPlan]
  with AliasHelper
  with JoinSelectionHelper {

  def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.partialAggregationOptimizationEnabled ||
        !conf.useHashAggregation ||
        plan.isInstanceOf[Subquery] ||
        !plan.containsAllPatterns(AGGREGATE, JOIN)) {
      // Defer during `OptimizeSubqueries`'s early per-subquery pass (rooted at `Subquery`) so
      // `MergeSubplans` sees unrewritten sibling subqueries; the main-plan pass traverses them.
      return plan
    }

    val dppProtected = dppProtectedPlans(plan)

    transformUpSkippingDppBuildPlans(plan, _.containsAllPatterns(AGGREGATE, JOIN)) {
      case agg @ Aggregate(groupingExps, aggExps, JoinWithOptionalProject(projectListOpt, j), _)
          if isEligibleRoot(agg, groupingExps, aggExps, projectListOpt, j) =>
        tryPushAggThroughJoinTree(agg, j, projectListOpt, dppProtected).getOrElse(agg)
    }
  }

  private def isEligibleRoot(
      agg: Aggregate,
      groupingExps: Seq[Expression],
      aggExps: Seq[NamedExpression],
      projectListOpt: Option[Seq[NamedExpression]],
      j: Join): Boolean = {
    !agg.isStreaming &&
      !hasDirectPartialAggregate(j) &&
      isSupportedJoin(j) &&
      groupingExps.forall(e => e.isInstanceOf[Attribute] && e.deterministic) &&
      aggExps.forall(_.deterministic) &&
      projectListOpt.forall(_.forall(_.deterministic))
  }

  private object SplittableInnerEquiJoin {
    def unapply(join: Join): Option[(Seq[Expression], Seq[Expression])] = join match {
      case ExtractEquiJoinKeys(Inner, leftKeys, rightKeys, None, _, _, _, _)
          if !join.isStreaming &&
            join.condition.forall(_.deterministic) &&
            !join.condition.exists(_.containsPattern(PLAN_EXPRESSION)) &&
            ExtractEquiJoinKeys.nullSafeKeysWithNullDefault(leftKeys).isEmpty =>
        Some((leftKeys, rightKeys))
      case _ => None
    }
  }

  private case class PushResult(
      plan: LogicalPlan,
      keyRewrites: Map[Expression, Expression] = Map.empty,
      // Keyed by `colAgg.canonicalized` (each column aggregate maps to at most one pushed node).
      pushedBuffers: Map[Expression, (Int, Seq[Attribute])] = Map.empty,
      mults: Seq[(Int, Attribute)] = Nil,
      pushed: Boolean = false,
      extraOutputs: Seq[Attribute] = Nil,
      unpushedAliases: Seq[Alias] = Nil)

  private def tryPushAggThroughJoinTree(
      agg: Aggregate,
      topJoin: Join,
      topProjOpt: Option[Seq[NamedExpression]],
      dppProtected: Set[LogicalPlan]): Option[LogicalPlan] = {
    val rawAggs =
      agg.aggregateExpressions.flatMap(_.collect { case ae: AggregateExpression => ae })
    if (rawAggs.exists(SplittableAggregate.unapply(_).isEmpty)) {
      return None
    }

    val colAggs = rawAggs.filter(_.references.nonEmpty)
    val totalMultAggKeys = rawAggs.collect {
      case ae if ae.aggregateFunction.asInstanceOf[SplittableAggregate].needsMultiplicity =>
        ae.canonicalized
    }.toSet

    val topProjList = topProjOpt.getOrElse(topJoin.output)
    val (noRefTopAliases, refTopProjList) =
      topProjList.distinctBy(_.exprId).partition(_.references.isEmpty)
    val groupAttrs = agg.groupingExpressions.map(_.asInstanceOf[Attribute])

    var nextNodeId = 0
    def freshId(): Int = { val id = nextNodeId; nextNodeId += 1; id }

    def pushDown(
        name: String,
        plan: LogicalPlan,
        joinKeys: Seq[Expression],
        projectList: Seq[NamedExpression],
        groupingExps: Seq[Attribute],
        colAggs: Seq[AggregateExpression],
        allowPush: Boolean,
        isRoot: Boolean): PushResult = {
      val unpushed = PushResult(plan, unpushedAliases = projectList.collect { case a: Alias => a })
      if (!allowPush || (!isRoot && isDppProtected(plan, dppProtected))) {
        return unpushed
      }

      val descended = plan match {
        case JoinWithOptionalProject(innerProjOpt, j)
            if (isRoot && innerProjOpt.isEmpty) ||
              (!isRoot && innerProjOpt.forall(_.forall(_.isInstanceOf[Attribute]))) =>
          SplittableInnerEquiJoin.unapply(j).flatMap { case (lKeys, rKeys) =>
            val condRefs = j.condition.map(_.references.toSeq).getOrElse(Nil)
            val allProj = (condRefs ++ projectList).distinctBy(_.exprId)
            val (lProj, rProj, remProj) =
              partitionBySide(allProj, j.left.outputSet, j.right.outputSet)(_.references)
            val (lParentKeys, rParentKeys, remKeys) =
              partitionBySide(joinKeys, j.left.outputSet, j.right.outputSet)(_.references)
            val lOut = AttributeSet(lProj.map(_.toAttribute))
            val rOut = AttributeSet(rProj.map(_.toAttribute))
            val (lAggs, rAggs, remAggs) = partitionBySide(colAggs, lOut, rOut)(_.references)
            if (remProj.nonEmpty || remKeys.nonEmpty || remAggs.nonEmpty) {
              None
            } else {
              val (allowLeft, allowRight) = if (isRoot || isSupportedJoin(j)) {
                (true, true)
              } else {
                getBroadcastHashJoinBuildSide(j, conf) match {
                  case Some(BuildLeft) => (false, true)
                  case Some(BuildRight) => (true, false)
                  case None => (true, true)
                }
              }
              val (lGroup, rGroup, _) = partitionBySide(groupingExps, lOut, rOut)(_.references)
              val resL = pushDown(
                if (isRoot) "left" else s"${name}_l", j.left, lParentKeys ++ lKeys,
                lProj, lGroup, lAggs, allowLeft, isRoot = false)
              val resR = pushDown(
                if (isRoot) "right" else s"${name}_r", j.right, rParentKeys ++ rKeys,
                rProj, rGroup, rAggs, allowRight, isRoot = false)

              val wrapperAttrs = innerProjOpt.map(_.map(_.asInstanceOf[Attribute]))
              def combine(rL: PushResult, rR: PushResult): Option[PushResult] = {
                if (!rL.pushed && !rR.pushed) return None
                val newLKeys = lKeys.map(k => rL.keyRewrites.getOrElse(k.canonicalized, k))
                val newRKeys = rKeys.map(k => rR.keyRewrites.getOrElse(k.canonicalized, k))
                val newCond = newLKeys.zip(newRKeys)
                  .map { case (l, r) => EqualTo(l, r): Expression }.reduceLeftOption(And)
                val newJoin = j.copy(left = rL.plan, right = rR.plan, condition = newCond)
                if (!preservesBroadcastPlan(j, newJoin, dppProtected)) return None
                val extra = (rL.extraOutputs ++ rR.extraOutputs).distinctBy(_.exprId)
                val outPlan = wrapperAttrs match {
                  case Some(origAttrs) =>
                    val kept =
                      (origAttrs.filter(newJoin.outputSet.contains) ++ extra).distinctBy(_.exprId)
                    if (kept == newJoin.output) newJoin else Project(kept, newJoin)
                  case None => newJoin
                }
                Some(PushResult(
                  plan = outPlan,
                  keyRewrites = rL.keyRewrites ++ rR.keyRewrites,
                  pushedBuffers = rL.pushedBuffers ++ rR.pushedBuffers,
                  mults = rL.mults ++ rR.mults,
                  pushed = true,
                  extraOutputs = extra,
                  unpushedAliases = rL.unpushedAliases ++ rR.unpushedAliases))
              }

              // Local broadcast rollback: thanks to the Locality Theorem, reverting the broadcast
              // build side never invalidates the probe side's multiplicities or buffers.
              val unpushedL =
                PushResult(j.left, unpushedAliases = lProj.collect { case a: Alias => a })
              val unpushedR =
                PushResult(j.right, unpushedAliases = rProj.collect { case a: Alias => a })
              combine(resL, resR).orElse {
                if (resL.pushed && resR.pushed) {
                  getBroadcastHashJoinBuildSide(j, conf) match {
                    case Some(BuildLeft) => combine(unpushedL, resR)
                    case Some(BuildRight) => combine(resL, unpushedR)
                    case None => None
                  }
                } else {
                  None
                }
              }
            }
          }
        case _ => None
      }

      descended.getOrElse {
        if (isRoot) {
          unpushed
        } else {
          tryPushNode(
            freshId, name, plan, joinKeys, projectList, groupingExps, colAggs,
            totalMultAggKeys, dppProtected).getOrElse(unpushed)
        }
      }
    }

    val res = pushDown(
      "root", topJoin, Nil, refTopProjList, groupAttrs, colAggs, allowPush = true, isRoot = true)
    if (!res.pushed) {
      return None
    }

    val baseProjectListOpt = Option.when(
      noRefTopAliases.nonEmpty || res.unpushedAliases.nonEmpty) {
      (res.plan.output ++ res.unpushedAliases ++ noRefTopAliases).distinctBy(_.exprId)
    }
    Some(rewriteFinalAggregate(agg, rawAggs, res, baseProjectListOpt))
  }

  private def tryPushNode(
      freshId: () => Int,
      name: String,
      plan: LogicalPlan,
      joinKeys: Seq[Expression],
      projectList: Seq[NamedExpression],
      groupingExps: Seq[Attribute],
      colAggs: Seq[AggregateExpression],
      totalMultAggKeys: Set[Expression],
      dppProtected: Set[LogicalPlan]): Option[PushResult] = {
    if (isDppProtected(plan, dppProtected) ||
        !joinKeys.forall(canPushUnconditionally) ||
        !projectList.forall(e => canPushUnconditionally(trimAliases(e))) ||
        !colAggs.forall(_.aggregateFunction.children.forall(canPushUnconditionally))) {
      return None
    }
    val bufAttrs = colAggs.flatMap(
      _.aggregateFunction.asInstanceOf[SplittableAggregate]
        .partialAggregateFunction.aggBufferAttributes)
    if (!Aggregate.supportsHashAggregate(bufAttrs, joinKeys ++ groupingExps)) {
      return None
    }
    val groupSet = AttributeSet(groupingExps)
    val underlyingGroupExps = projectList.filter(ne => groupSet.contains(ne.toAttribute))
    val unwrappedGroupExps = underlyingGroupExps.map {
      case Alias(child, _) => child
      case other => other
    }
    if (isAlreadyReduced(plan, ExpressionSet(joinKeys ++ unwrappedGroupExps))) {
      return None
    }
    val ratio = EstimationUtils.estimateGroupReductionRatio(
      AttributeSet(joinKeys ++ underlyingGroupExps).toSeq, plan)
    if (!meetsBenefitRatio(ratio)) {
      return None
    }

    val nodeId = freshId()
    val ownedKeys = colAggs.map(_.canonicalized).toSet
    val needMult = totalMultAggKeys.exists(!ownedKeys.contains(_))
    val (keyRewrites, complexJoinKeys) = pullOutJoinKeys(name, joinKeys, projectList, groupingExps)

    val partialAggs = new ArrayBuffer[AggregateExpression]()
    val allBuffers = new ArrayBuffer[Attribute]()
    val buffersByKey = mutable.LinkedHashMap.empty[Expression, (Int, Seq[Attribute])]
    colAggs.foreach { ae =>
      buffersByKey.getOrElseUpdate(ae.canonicalized, {
        val targetFn = ae.aggregateFunction.asInstanceOf[SplittableAggregate]
          .partialAggregateFunction
        val bufs = targetFn.aggBufferAttributes.map(_.newInstance())
        partialAggs += ae.copy(aggregateFunction = targetFn, mode = Partial)
        allBuffers ++= bufs
        (nodeId, bufs)
      })
    }
    val multAttr = Option.when(needMult) {
      val countOne = Count(Literal(1))
      val buf = countOne.aggBufferAttributes.head.newInstance()
      partialAggs += AggregateExpression(countOne, Partial, isDistinct = false)
      allBuffers += buf
      buf
    }

    val rewrittenJoinKeys = joinKeys.map(k => keyRewrites.getOrElse(k.canonicalized, k))
    val groupingAttrs =
      (rewrittenJoinKeys.collect { case a: Attribute => a } ++ groupingExps).distinctBy(_.exprId)
    val rawProjectList = (projectList ++ complexJoinKeys).distinctBy(_.exprId)
    val required = AttributeSet(groupingAttrs ++ partialAggs)
    val partialChild =
      collapseTopProject(rawProjectList.filter(e => required.contains(e.toAttribute)), plan)
    val pa = PartialAggregate(groupingAttrs, partialAggs.toSeq, allBuffers.toSeq, partialChild)
    Some(PushResult(
      plan = pa,
      keyRewrites = keyRewrites,
      pushedBuffers = buffersByKey.toMap,
      mults = multAttr.map(nodeId -> _).toSeq,
      pushed = true,
      extraOutputs = pa.output.filterNot(plan.outputSet.contains)))
  }

  private def pullOutJoinKeys(
      name: String,
      joinKeys: Seq[Expression],
      projectList: Seq[NamedExpression],
      groupingExps: Seq[Attribute]): (Map[Expression, Expression], Seq[NamedExpression]) = {
    val groupingAttrSet = AttributeSet(groupingExps)
    val availableGroupingAttrs =
      groupingAttrSet ++ AttributeSet(joinKeys.collect { case a: Attribute => a })
    val groupingAliases = projectList.collect {
      case a: Alias if groupingAttrSet.contains(a.toAttribute) => a
    }

    val complexJoinKeyMap = mutable.LinkedHashMap.empty[Expression, NamedExpression]
    val keyRewrites = mutable.HashMap.empty[Expression, Expression]
    joinKeys.foreach {
      case _: Attribute =>
      case o =>
        val keepOnJoin = o.references.nonEmpty &&
          o.references.subsetOf(availableGroupingAttrs) &&
          (o.references.forall(a => hasExactKeyRepresentation(a.dataType)) ||
            (o.isInstanceOf[KnownFloatingPointNormalized] && o.references.size == 1 &&
              o.semanticEquals(NormalizeFloatingNumbers.normalize(o.references.head))))
        val rewritten = groupingAliases
          .find(a => a.child.semanticEquals(o) && a.dataType == o.dataType)
          .map(_.toAttribute)
          .orElse(Option.when(keepOnJoin)(o))
          .getOrElse {
            complexJoinKeyMap
              .getOrElseUpdate(o.canonicalized, Alias(o, s"_pullout_$name")())
              .toAttribute
          }
        keyRewrites.put(o.canonicalized, rewritten)
    }
    (keyRewrites.toMap, complexJoinKeyMap.values.toSeq)
  }

  private def rewriteFinalAggregate(
      agg: Aggregate,
      rawAggs: Seq[AggregateExpression],
      res: PushResult,
      baseProjectListOpt: Option[Seq[NamedExpression]]): Aggregate = {
    val inputAliases = mutable.LinkedHashMap.empty[Expression, Alias]
    val bufferAliases = mutable.LinkedHashMap.empty[Expression, Alias]
    val rewrittenByKey = mutable.HashMap.empty[Expression, AggregateExpression]

    def materializeInput(e: Expression): Attribute =
      inputAliases.getOrElseUpdate(e.canonicalized, Alias(e, "_single_row_input")()).toAttribute
    def materializeBuffer(e: Expression): Attribute =
      bufferAliases.getOrElseUpdate(e.canonicalized, Alias(e, "_merged_buf")()).toAttribute

    rawAggs.foreach { ae =>
      val key = ae.canonicalized
      rewrittenByKey.getOrElseUpdate(key, {
        val fn = ae.aggregateFunction.asInstanceOf[SplittableAggregate]
        val (ownerIdOpt, bufferAttrsOpt) = res.pushedBuffers.get(key) match {
          case Some((id, bufs)) => (Some(id), Some(bufs))
          case None => (None, None)
        }
        val otherMults = res.mults.collect {
          case (id, attr) if !ownerIdOpt.contains(id) => attr
        }
        val newFn = fn.mergeScaled(bufferAttrsOpt, otherMults, materializeInput, materializeBuffer)
        ae.copy(aggregateFunction = newFn, mode = Complete)
      })
    }

    val newAggExprs = agg.aggregateExpressions.map { expr =>
      expr.transformDown {
        case ae: AggregateExpression => rewrittenByKey(ae.canonicalized)
      }.asInstanceOf[NamedExpression]
    }
    val aggRefs = AttributeSet(agg.groupingExpressions ++ newAggExprs)
    val layer1Needed = aggRefs ++ AttributeSet(bufferAliases.values)
    val baseNeeded = layer1Needed ++ AttributeSet(inputAliases.values)
    val basePlan = baseProjectListOpt match {
      case Some(baseList) =>
        collapseTopProject(baseList.filter(e => baseNeeded.contains(e.toAttribute)), res.plan)
      case None => res.plan
    }
    val layer1Plan = if (inputAliases.isEmpty) {
      basePlan
    } else {
      collapseTopProject(
        basePlan.output.filter(layer1Needed.contains) ++ inputAliases.values, basePlan)
    }
    val mergeChild = if (bufferAliases.isEmpty) {
      if (layer1Plan.output.forall(aggRefs.contains)) layer1Plan
      else collapseTopProject(layer1Plan.output.filter(aggRefs.contains), layer1Plan)
    } else {
      collapseTopProject(
        layer1Plan.output.filter(aggRefs.contains) ++ bufferAliases.values, layer1Plan)
    }
    agg.copy(aggregateExpressions = newAggExprs, child = mergeChild)
  }

  private def collapseTopProject(
      upper: Seq[NamedExpression],
      child: LogicalPlan): LogicalPlan = {
    if (upper == child.output) {
      return child
    }
    val collapsed = child match {
      case p: Project =>
        val lowerNeeded = AttributeSet(upper)
        val prunedLower = p.projectList.filter(e => lowerNeeded.contains(e.toAttribute))
        if (CollapseProject.canCollapseExpressions(
            upper, prunedLower, conf.getConf(SQLConf.COLLAPSE_PROJECT_ALWAYS_INLINE))) {
          Project(CollapseProject.buildCleanedProjectList(upper, prunedLower), p.child)
        } else {
          val lowerPlan =
            if (prunedLower == p.child.output) p.child else Project(prunedLower, p.child)
          Project(upper, lowerPlan)
        }
      case _ =>
        Project(upper, child)
    }
    if (collapsed.projectList == collapsed.child.output) collapsed.child else collapsed
  }

  private def partitionBySide[T](
      items: Seq[T],
      leftOutput: AttributeSet,
      rightOutput: AttributeSet)(
      refs: T => AttributeSet): (Seq[T], Seq[T], Seq[T]) = {
    val (leftItems, rest) = items.partition(refs(_).subsetOf(leftOutput))
    val (rightItems, remaining) = rest.partition(refs(_).subsetOf(rightOutput))
    (leftItems, rightItems, remaining)
  }

  private def canPushUnconditionally(expr: Expression): Boolean =
    expr.deterministic && !expr.containsPattern(PLAN_EXPRESSION) && !expr.exists {
      case _: AttributeReference | _: Literal | _: ResolvedCollation |
           _: If | _: CaseWhen | _: Upper | _: Lower => false
      case e => !ExprUtils.isTotalOperator(e)
    }
}
