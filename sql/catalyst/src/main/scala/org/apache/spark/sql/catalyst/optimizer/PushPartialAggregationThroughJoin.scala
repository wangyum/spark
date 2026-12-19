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

import scala.annotation.tailrec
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
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.internal.SQLConf

/**
 * Pushes map-side-only [[PartialAggregate]] operator(s) down an inner equi-join tree (single join
 * or multi-way star/snowflake/M:N join tree) beneath an [[Aggregate]] whose aggregate functions
 * all implement [[SplittableAggregate]]:
 *  - Recursively descends through contiguous inner equi-joins to push partial aggregation as close
 *    to reducible leaf scans as possible (e.g. a fact table below multiple dimension joins, or an
 *    M:N dimension table at any depth in the join tree), falling back to pushing an intermediate
 *    join subtree when joining eliminates a high-cardinality key.
 *  - Any pushed branch emits its own aggregates' native `Partial` buffers and, whenever any
 *    non-idempotent aggregate lives outside that branch, a `partial_count(1)` row multiplicity.
 *  - The outer [[Aggregate]] merges pre-aggregated buffers and chains any opposite-branch
 *    multiplicities via [[SplittableAggregate]] and [[MergeBuffer]] without adding a second
 *    logical aggregate operator.
 *
 * Duplicate-agnostic join deduplication (all-`DISTINCT` aggregates over inner/outer/cross joins
 * and `LeftSemi`/`LeftAnti` right sides) is handled separately by [[PushPartialDeduplication]].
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

  private sealed trait JoinTree {
    def id: Int
    def name: String
    def plan: LogicalPlan
    def joinKeys: Seq[Expression]
    def projectList: Seq[NamedExpression]
    def groupingExps: Seq[Attribute]
    def colAggs: Seq[AggregateExpression]
    def allowPush: Boolean
  }

  private case class JoinLeaf(
      id: Int,
      name: String,
      plan: LogicalPlan,
      joinKeys: Seq[Expression],
      projectList: Seq[NamedExpression],
      groupingExps: Seq[Attribute],
      colAggs: Seq[AggregateExpression],
      allowPush: Boolean) extends JoinTree

  private case class JoinBranch(
      id: Int,
      name: String,
      join: Join,
      wrapperAttrs: Option[Seq[Attribute]],
      left: JoinTree,
      right: JoinTree,
      leftKeys: Seq[Expression],
      rightKeys: Seq[Expression],
      joinKeys: Seq[Expression],
      projectList: Seq[NamedExpression],
      groupingExps: Seq[Attribute],
      colAggs: Seq[AggregateExpression],
      allowPush: Boolean) extends JoinTree {
    override def plan: LogicalPlan = wrapperAttrs.map(Project(_, join)).getOrElse(join)
  }

  private case class PartialSideSpec(
      partialAggExprs: Seq[AggregateExpression],
      bufferAttrs: Seq[Attribute],
      buffersByKey: Map[Expression, Seq[Attribute]],
      multAttr: Option[Attribute])

  private case class RebuiltTree(
      plan: LogicalPlan,
      keyRewrites: Map[Expression, Expression],
      // Keyed by `(pushedNodeId, agg.canonicalized)` so two pushed branches emitting
      // `partial_count(1)` never overwrite each other's buffer attributes.
      pushedBuffers: Map[(Int, Expression), Seq[Attribute]],
      mults: Seq[(Int, Attribute)],
      pushedIds: Set[Int],
      extraOutputs: Seq[Attribute],
      unpushedAliases: Seq[Alias])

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

    val (noRefAggs, colAggs) = rawAggs.partition(_.references.isEmpty)
    if (!noRefAggs.forall(_.aggregateFunction.children.forall(canPushUnconditionally))) {
      return None
    }
    val noRefBufAttrs = noRefAggs.flatMap(
      _.aggregateFunction.asInstanceOf[SplittableAggregate]
        .partialAggregateFunction.aggBufferAttributes)
    if (!Aggregate.isAggregateBufferMutable(DataTypeUtils.fromAttributes(noRefBufAttrs))) {
      return None
    }

    val topProjList = topProjOpt.getOrElse(topJoin.output)
    val (noRefTopAliases, refTopProjList) =
      topProjList.distinctBy(_.exprId).partition(_.references.isEmpty)
    val groupAttrs = agg.groupingExpressions.map(_.asInstanceOf[Attribute])

    var nextNodeId = 0
    def freshId(): Int = { val id = nextNodeId; nextNodeId += 1; id }

    // Build the contiguous Inner Equi-Join tree starting at `topJoin`. If `topJoin` itself cannot
    // split projections/aggregates cleanly across its two sides, bail out.
    val rootTree = buildJoinBranch(
      freshId, "root", topJoin, wrapperAttrs = None, Nil, refTopProjList, groupAttrs, colAggs,
      isRoot = true, dppProtected).getOrElse(return None)

    val totalMultAggKeys = rawAggs.collect {
      case ae if ae.aggregateFunction.asInstanceOf[SplittableAggregate].needsMultiplicity =>
        ae.canonicalized
    }.toSet

    @tailrec
    def tryPlan(disabledIds: Set[Int]): Option[LogicalPlan] = {
      val selected = selectPushed(rootTree, disabledIds, dppProtected)
      if (selected.isEmpty) {
        return None
      }
      // Assign zero-reference aggregates (e.g. COUNT(*)) to the pushed node with strongest
      // reduction (tie-breaking left-to-right).
      val noRefOwnerId = selected.minBy(_._2)._1
      val ownedAggsById = selected.map { case (id, _, nodeColAggs) =>
        id -> (if (id == noRefOwnerId) nodeColAggs ++ noRefAggs else nodeColAggs)
      }.toMap
      val ownerByAggKey = ownedAggsById.flatMap { case (id, aggs) =>
        aggs.map(_.canonicalized -> id)
      }

      rebuildTree(rootTree, ownedAggsById, totalMultAggKeys, dppProtected) match {
        case Left(idsToDisable) =>
          tryPlan(disabledIds ++ idsToDisable)
        case Right(rebuilt) =>
          val baseProjectListOpt = Option.when(
            noRefTopAliases.nonEmpty || rebuilt.unpushedAliases.nonEmpty) {
            (rebuilt.plan.output ++ rebuilt.unpushedAliases ++ noRefTopAliases).distinctBy(_.exprId)
          }
          Some(rewriteFinalAggregate(agg, rawAggs, ownerByAggKey, rebuilt, baseProjectListOpt))
      }
    }

    tryPlan(Set.empty)
  }

  private def buildJoinBranch(
      freshId: () => Int,
      name: String,
      j: Join,
      wrapperAttrs: Option[Seq[Attribute]],
      parentJoinKeys: Seq[Expression],
      projectList: Seq[NamedExpression],
      groupingExps: Seq[Attribute],
      colAggs: Seq[AggregateExpression],
      isRoot: Boolean,
      dppProtected: Set[LogicalPlan]): Option[JoinBranch] = {
    val (lKeys, rKeys) = SplittableInnerEquiJoin.unapply(j).getOrElse(return None)
    val condRefs = j.condition.map(_.references.toSeq).getOrElse(Nil)
    val allProj = (condRefs ++ projectList).distinctBy(_.exprId)
    val (lProj, rProj, remProj) =
      partitionBySide(allProj, j.left.outputSet, j.right.outputSet)(_.references)
    val (lParentKeys, rParentKeys, remKeys) =
      partitionBySide(parentJoinKeys, j.left.outputSet, j.right.outputSet)(_.references)
    val lOut = AttributeSet(lProj.map(_.toAttribute))
    val rOut = AttributeSet(rProj.map(_.toAttribute))
    val (lAggs, rAggs, remAggs) = partitionBySide(colAggs, lOut, rOut)(_.references)
    if (remProj.nonEmpty || remKeys.nonEmpty || remAggs.nonEmpty) {
      return None
    }

    val (allowLeft, allowRight) = if (isRoot || isSupportedJoin(j)) {
      (true, true)
    } else {
      // Inside a larger supported join tree, still allow pushing into the streamed/probe side of
      // an inner non-expanding BHJ while leaving its small build side untouched.
      getBroadcastHashJoinBuildSide(j, conf) match {
        case Some(BuildLeft) => (false, true)
        case Some(BuildRight) => (true, false)
        case None => (true, true)
      }
    }
    val (lGroup, rGroup, _) = partitionBySide(groupingExps, lOut, rOut)(_.references)
    val leftName = if (isRoot) "left" else s"${name}_l"
    val rightName = if (isRoot) "right" else s"${name}_r"
    Some(JoinBranch(
      id = freshId(),
      name = name,
      join = j,
      wrapperAttrs = wrapperAttrs,
      left = buildChildTree(
        freshId, leftName, j.left, lParentKeys ++ lKeys, lProj, lGroup, lAggs,
        allowLeft, dppProtected),
      right = buildChildTree(
        freshId, rightName, j.right, rParentKeys ++ rKeys, rProj, rGroup, rAggs,
        allowRight, dppProtected),
      leftKeys = lKeys,
      rightKeys = rKeys,
      joinKeys = parentJoinKeys,
      projectList = projectList,
      groupingExps = groupingExps,
      colAggs = colAggs,
      allowPush = !isRoot))
  }

  private def buildChildTree(
      freshId: () => Int,
      name: String,
      sidePlan: LogicalPlan,
      joinKeys: Seq[Expression],
      projectList: Seq[NamedExpression],
      groupingExps: Seq[Attribute],
      colAggs: Seq[AggregateExpression],
      allowPush: Boolean,
      dppProtected: Set[LogicalPlan]): JoinTree = {
    val canPush = allowPush && !isDppProtected(sidePlan, dppProtected)
    val branchOpt = if (!canPush) {
      None
    } else {
      sidePlan match {
        case JoinWithOptionalProject(innerProjOpt, j)
            if innerProjOpt.forall(_.forall(_.isInstanceOf[Attribute])) =>
          buildJoinBranch(
            freshId, name, j, innerProjOpt.map(_.map(_.asInstanceOf[Attribute])),
            joinKeys, projectList, groupingExps, colAggs, isRoot = false, dppProtected)
        case _ => None
      }
    }
    branchOpt.getOrElse(JoinLeaf(
      freshId(), name, sidePlan, joinKeys, projectList, groupingExps, colAggs, canPush))
  }

  private def selectPushed(
      tree: JoinTree,
      disabledIds: Set[Int],
      dppProtected: Set[LogicalPlan]): Seq[(Int, Double, Seq[AggregateExpression])] = tree match {
    case leaf: JoinLeaf =>
      if (!disabledIds.contains(leaf.id) && leaf.allowPush) {
        eligibleBenefitRatio(leaf, dppProtected).map(r => (leaf.id, r, leaf.colAggs)).toSeq
      } else {
        Nil
      }
    case branch: JoinBranch =>
      val childPushed = selectPushed(branch.left, disabledIds, dppProtected) ++
        selectPushed(branch.right, disabledIds, dppProtected)
      if (childPushed.nonEmpty) {
        childPushed
      } else if (!disabledIds.contains(branch.id) && branch.allowPush) {
        eligibleBenefitRatio(branch, dppProtected).map(r => (branch.id, r, branch.colAggs)).toSeq
      } else {
        Nil
      }
  }

  private def rebuildTree(
      tree: JoinTree,
      ownedAggsById: Map[Int, Seq[AggregateExpression]],
      totalMultAggKeys: Set[Expression],
      dppProtected: Set[LogicalPlan]): Either[Set[Int], RebuiltTree] = {
    ownedAggsById.get(tree.id) match {
      case Some(sideAggs) =>
        val ownedKeys = sideAggs.map(_.canonicalized).toSet
        val needMult = totalMultAggKeys.exists(!ownedKeys.contains(_))
        val (keyRewrites, complexJoinKeys) = pullOutJoinKeys(tree)
        val spec = buildPartialSideSpec(sideAggs, needMult)
        val rewrittenJoinKeys = tree.joinKeys.map(k => keyRewrites.getOrElse(k.canonicalized, k))
        val groupingAttrs = (rewrittenJoinKeys.collect { case a: Attribute => a } ++
          tree.groupingExps).distinctBy(_.exprId)
        val rawProjectList = (tree.projectList ++ complexJoinKeys).distinctBy(_.exprId)
        val required = AttributeSet(groupingAttrs ++ spec.partialAggExprs)
        val prunedList = rawProjectList.filter(e => required.contains(e.toAttribute))
        val partialChild = collapseTopProject(prunedList, tree.plan)
        val pa = PartialAggregate(
          groupingAttrs, spec.partialAggExprs, spec.bufferAttrs, partialChild)
        val extraOutputs = pa.output.filterNot(tree.plan.outputSet.contains)
        Right(RebuiltTree(
          plan = pa,
          keyRewrites = keyRewrites,
          pushedBuffers = spec.buffersByKey.map { case (k, v) => (tree.id, k) -> v },
          mults = spec.multAttr.map(tree.id -> _).toSeq,
          pushedIds = Set(tree.id),
          extraOutputs = extraOutputs,
          unpushedAliases = Nil))

      case None => tree match {
        case leaf: JoinLeaf =>
          Right(RebuiltTree(
            plan = leaf.plan,
            keyRewrites = Map.empty,
            pushedBuffers = Map.empty,
            mults = Nil,
            pushedIds = Set.empty,
            extraOutputs = Nil,
            unpushedAliases = leaf.projectList.collect { case a: Alias => a }))

        case branch: JoinBranch =>
          for {
            resL <- rebuildTree(branch.left, ownedAggsById, totalMultAggKeys, dppProtected)
            resR <- rebuildTree(branch.right, ownedAggsById, totalMultAggKeys, dppProtected)
            rebuilt <- {
              val newLeftKeys = branch.leftKeys.map(
                k => resL.keyRewrites.getOrElse(k.canonicalized, k))
              val newRightKeys = branch.rightKeys.map(
                k => resR.keyRewrites.getOrElse(k.canonicalized, k))
              val newCond = newLeftKeys.zip(newRightKeys)
                .map { case (l, r) => EqualTo(l, r): Expression }.reduceLeftOption(And)
              val newJoin =
                branch.join.copy(left = resL.plan, right = resR.plan, condition = newCond)
              if (!preservesBroadcastPlan(branch.join, newJoin, dppProtected)) {
                val toDisable = if (resL.pushedIds.nonEmpty && resR.pushedIds.nonEmpty) {
                  getBroadcastHashJoinBuildSide(branch.join, conf) match {
                    case Some(BuildLeft) => resL.pushedIds
                    case Some(BuildRight) => resR.pushedIds
                    case None => resL.pushedIds ++ resR.pushedIds
                  }
                } else {
                  resL.pushedIds ++ resR.pushedIds
                }
                Left(toDisable)
              } else {
                val extra = (resL.extraOutputs ++ resR.extraOutputs).distinctBy(_.exprId)
                val outPlan = branch.wrapperAttrs match {
                  case Some(origAttrs) if resL.pushedIds.nonEmpty || resR.pushedIds.nonEmpty =>
                    val kept =
                      (origAttrs.filter(newJoin.outputSet.contains) ++ extra).distinctBy(_.exprId)
                    if (kept == newJoin.output) newJoin else Project(kept, newJoin)
                  case Some(origAttrs) => Project(origAttrs, newJoin)
                  case None => newJoin
                }
                Right(RebuiltTree(
                  plan = outPlan,
                  keyRewrites = resL.keyRewrites ++ resR.keyRewrites,
                  pushedBuffers = resL.pushedBuffers ++ resR.pushedBuffers,
                  mults = resL.mults ++ resR.mults,
                  pushedIds = resL.pushedIds ++ resR.pushedIds,
                  extraOutputs = extra,
                  unpushedAliases = resL.unpushedAliases ++ resR.unpushedAliases))
              }
            }
          } yield rebuilt
      }
    }
  }

  private def eligibleBenefitRatio(
      side: JoinTree,
      dppProtected: Set[LogicalPlan]): Option[Double] = {
    if (isDppProtected(side.plan, dppProtected) ||
        !side.joinKeys.forall(canPushUnconditionally) ||
        !side.projectList.forall(e => canPushUnconditionally(trimAliases(e))) ||
        !side.colAggs.forall(_.aggregateFunction.children.forall(canPushUnconditionally))) {
      return None
    }
    val bufAttrs = side.colAggs.flatMap(
      _.aggregateFunction.asInstanceOf[SplittableAggregate]
        .partialAggregateFunction.aggBufferAttributes)
    if (!Aggregate.supportsHashAggregate(bufAttrs, side.joinKeys ++ side.groupingExps)) {
      return None
    }
    val groupSet = AttributeSet(side.groupingExps)
    val underlyingGroupingExps = side.projectList.filter(ne => groupSet.contains(ne.toAttribute))
    val unwrappedGroupExps = underlyingGroupingExps.map {
      case Alias(child, _) => child
      case other => other
    }
    if (isAlreadyReduced(side.plan, ExpressionSet(side.joinKeys ++ unwrappedGroupExps))) {
      return None
    }
    val ratio = EstimationUtils.estimateGroupReductionRatio(
      AttributeSet(side.joinKeys ++ underlyingGroupingExps).toSeq, side.plan)
    if (meetsBenefitRatio(ratio)) Some(ratio) else None
  }

  private def pullOutJoinKeys(
      side: JoinTree): (Map[Expression, Expression], Seq[NamedExpression]) = {
    val groupingAttrSet = AttributeSet(side.groupingExps)
    val availableGroupingAttrs =
      groupingAttrSet ++ AttributeSet(side.joinKeys.collect { case a: Attribute => a })
    val groupingAliases = side.projectList.collect {
      case a: Alias if groupingAttrSet.contains(a.toAttribute) => a
    }

    val complexJoinKeyMap = mutable.LinkedHashMap.empty[Expression, NamedExpression]
    val keyRewrites = mutable.HashMap.empty[Expression, Expression]
    side.joinKeys.foreach {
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
              .getOrElseUpdate(o.canonicalized, Alias(o, s"_pullout_${side.name}")())
              .toAttribute
          }
        keyRewrites.put(o.canonicalized, rewritten)
    }
    (keyRewrites.toMap, complexJoinKeyMap.values.toSeq)
  }

  private def buildPartialSideSpec(
      sideAggs: Seq[AggregateExpression],
      needMult: Boolean): PartialSideSpec = {
    val partialAggs = new ArrayBuffer[AggregateExpression]()
    val allBuffers = new ArrayBuffer[Attribute]()
    val buffersByKey = mutable.LinkedHashMap.empty[Expression, Seq[Attribute]]

    def addPartialAgg(ae: AggregateExpression, targetFn: DeclarativeAggregate): Seq[Attribute] = {
      buffersByKey.getOrElseUpdate(ae.canonicalized, {
        val partialAe = ae.copy(aggregateFunction = targetFn, mode = Partial)
        val bufferAttrs = targetFn.aggBufferAttributes.map(_.newInstance())
        partialAggs += partialAe
        allBuffers ++= bufferAttrs
        bufferAttrs
      })
    }

    sideAggs.foreach { ae =>
      val targetFn = ae.aggregateFunction.asInstanceOf[SplittableAggregate]
        .partialAggregateFunction
      addPartialAgg(ae, targetFn)
    }
    val multAttr = Option.when(needMult) {
      val countOne = Count(Literal(1))
      addPartialAgg(AggregateExpression(countOne, Complete, isDistinct = false), countOne).head
    }
    PartialSideSpec(partialAggs.toSeq, allBuffers.toSeq, buffersByKey.toMap, multAttr)
  }

  private def rewriteFinalAggregate(
      agg: Aggregate,
      rawAggs: Seq[AggregateExpression],
      ownerByAggKey: Map[Expression, Int],
      rebuilt: RebuiltTree,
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
        val ownerIdOpt = ownerByAggKey.get(key)
        val otherMults = rebuilt.mults.collect {
          case (id, attr) if !ownerIdOpt.contains(id) => attr
        }
        val newFn = ownerIdOpt match {
          case Some(ownerId) =>
            fn.mergeFromPartial(
              rebuilt.pushedBuffers((ownerId, key)), otherMults, materializeBuffer)
          case None if !fn.needsMultiplicity || otherMults.isEmpty =>
            fn
          case None =>
            fn.scaleSingleRow(otherMults, materializeInput, materializeBuffer)
        }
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
        collapseTopProject(baseList.filter(e => baseNeeded.contains(e.toAttribute)), rebuilt.plan)
      case None => rebuilt.plan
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
