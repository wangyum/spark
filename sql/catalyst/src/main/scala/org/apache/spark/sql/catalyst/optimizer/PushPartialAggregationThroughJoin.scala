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

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.optimizer.JoinPushdownGuard._
import org.apache.spark.sql.catalyst.planning.ExtractEquiJoinKeys
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, TreePatternBits}
import org.apache.spark.sql.catalyst.trees.TreePattern.{AGGREGATE, JOIN, PLAN_EXPRESSION}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{Decimal, DecimalType, DoubleType}

/**
 * Single-pass N-way map-side [[PartialAggregate]] pushdown through equi-join trees beneath an
 * [[Aggregate]] whose functions implement [[SplittableAggregate]] (plus key-pruned `Inner`
 * `DISTINCT`), using the Locality Theorem of Multiplicity and [[MergeBuffer]] for post-join
 * merging.
 *
 * Duplicate-agnostic set deduplication (`LeftSemi`/`LeftAnti`/`ExistenceJoin` right subtrees,
 * outer/cross/non-equi `DISTINCT`, and all-DISTINCT aggregates) is handled physically before
 * shuffle exchanges by `InsertPartialDeduplication`.
 */
object PushPartialAggregationThroughJoin extends Rule[LogicalPlan]
  with AliasHelper
  with PredicateHelper {

  private val targetPattern: TreePatternBits => Boolean = p =>
    p.containsAllPatterns(AGGREGATE, JOIN)

  def apply(plan: LogicalPlan): LogicalPlan = {
    if (!conf.pushPartialAggregationThroughJoinEnabled ||
        !conf.useHashAggregation ||
        plan.isInstanceOf[Subquery] ||
        !targetPattern(plan)) {
      // Defer during `OptimizeSubqueries`'s early per-subquery pass (rooted at `Subquery`) so
      // `MergeSubplans` sees unrewritten sibling subqueries; the main-plan pass traverses them.
      return plan
    }

    val guard = SafetyGuard(plan, conf)
    guard.traverse(plan, targetPattern) {
      case agg @ Aggregate(_, _, JoinWithOptionalProject(projOpt, j), _)
          if isEligibleAggRoot(agg, projOpt, j) =>
        push(agg, j, projOpt, guard).getOrElse(agg)
    }
  }

  private def isEligibleAggRoot(
      agg: Aggregate,
      projOpt: Option[Seq[NamedExpression]],
      j: Join): Boolean = {
    !agg.isStreaming &&
      !hasDirectPartialAggregate(j) &&
      hasDeeperShuffle(j, conf) &&
      agg.groupingExpressions.forall(_.isInstanceOf[Attribute]) &&
      j.condition.forall(_.deterministic) &&
      agg.groupingExpressions.forall(_.deterministic) &&
      agg.aggregateExpressions.forall(_.deterministic) &&
      projOpt.forall(_.forall(_.deterministic))
  }

  private case class PushedBuffer(
      attrs: Seq[Attribute],
      ownMult: Option[Attribute],
      keepOuterFilter: Boolean)

  private case class AggDemand(
      ae: AggregateExpression,
      fnRefs: AttributeSet,
      filterRefs: AttributeSet) {
    def isOwnedBy(out: AttributeSet): Boolean =
      (fnRefs.nonEmpty && fnRefs.subsetOf(out)) ||
        (fnRefs.isEmpty && filterRefs.nonEmpty && filterRefs.subsetOf(out))
  }

  private case class PushResult(
      plan: LogicalPlan,
      keyRewrites: Map[Expression, Expression] = Map.empty,
      pushedBuffers: Map[Expression, PushedBuffer] = Map.empty,
      mults: Seq[Attribute] = Nil)

  private case class JoinKeyPlan(
      groupingAttrs: Seq[Attribute],
      cboGroupingExps: ExpressionSet,
      keyRewrites: Map[Expression, Expression],
      pulledAliases: Seq[Alias])

  private case class EquiKeyPair(
      left: Expression,
      right: Expression,
      isNullSafe: Boolean) {
    def toCondition(newLeft: Expression, newRight: Expression): Expression =
      if (isNullSafe) EqualNullSafe(newLeft, newRight) else EqualTo(newLeft, newRight)
  }

  private def push(
      agg: Aggregate,
      topJoin: Join,
      topProjOpt: Option[Seq[NamedExpression]],
      guard: SafetyGuard): Option[LogicalPlan] = {
    val distinctAggs = agg.aggregateExpressions
      .flatMap(_.collect { case ae: AggregateExpression => ae })
      .distinctBy(_.canonicalized)
    // Pure DISTINCT join trees containing outer/cross joins defer to physical
    // `InsertPartialDeduplication` so both sides can be deduplicated at shuffle boundaries
    // without pulling post-join aliases (such as `COALESCE` over a null-supplying side) below an
    // outer join.
    def hasOuterOrCross(p: LogicalPlan): Boolean = p match {
      case j: Join =>
        j.joinType match {
          case LeftOuter | RightOuter | FullOuter | Cross => true
          case _ => hasOuterOrCross(j.left) || hasOuterOrCross(j.right)
        }
      case Project(_, child) => hasOuterOrCross(child)
      case _ => false
    }
    if (distinctAggs.exists(SplittableAggregate.unapply(_).isEmpty) ||
        (distinctAggs.isEmpty && hasOuterOrCross(topJoin))) {
      return None
    }
    new Session(agg, topJoin, topProjOpt, distinctAggs, guard).run()
  }

  private def extractEquiJoinKeys(join: Join): Option[Seq[EquiKeyPair]] = join match {
    case ExtractEquiJoinKeys(
        Inner | LeftOuter | RightOuter | LeftSemi | LeftAnti,
        _, _, None, Some(keyCond), left, right, _)
        if !join.isStreaming &&
          join.condition.forall(_.deterministic) &&
          !join.condition.exists(_.containsPattern(PLAN_EXPRESSION)) =>
      val preds = splitConjunctivePredicates(keyCond)
      val pairs = preds.flatMap {
        case e @ Equality(l, r) if l.references.nonEmpty && r.references.nonEmpty =>
          val isNullSafe = e.isInstanceOf[EqualNullSafe]
          if (canEvaluate(l, left) && canEvaluate(r, right)) {
            Some(EquiKeyPair(l, r, isNullSafe))
          } else if (canEvaluate(l, right) && canEvaluate(r, left)) {
            Some(EquiKeyPair(r, l, isNullSafe))
          } else {
            None
          }
        case _ => None
      }
      Option.when(pairs.length == preds.length)(pairs)
    case _ => None
  }

  private def canKeepJoinKeyOnJoin(key: Expression, availableAttrs: AttributeSet): Boolean =
    key.references.nonEmpty &&
      key.references.subsetOf(availableAttrs) &&
      (key.references.forall(a => hasExactKeyRepresentation(a.dataType)) ||
        (key.isInstanceOf[KnownFloatingPointNormalized] && key.references.size == 1 &&
          key.semanticEquals(NormalizeFloatingNumbers.normalize(key.references.head))))

  private final class Session(
      agg: Aggregate,
      topJoin: Join,
      topProjOpt: Option[Seq[NamedExpression]],
      distinctAggs: Seq[AggregateExpression],
      guard: SafetyGuard) {

    // --- Step 1: Root query demands ---

    private val topProjList: Seq[NamedExpression] =
      topProjOpt.getOrElse(topJoin.output).distinctBy(_.exprId)
    private val aliasNodes: AttributeMap[Alias] = getAliasMap(topProjList)
    private val totalMultAggKeys: Set[Expression] = distinctAggs.collect {
      case ae if ae.aggregateFunction.asInstanceOf[SplittableAggregate].needsMultiplicity =>
        ae.canonicalized
    }.toSet

    private val groupAttrs: Seq[Attribute] =
      agg.groupingExpressions.map(_.asInstanceOf[Attribute]).distinctBy(_.exprId)
    private val refGroups: Seq[(Attribute, AttributeSet)] =
      groupAttrs.map(g => g -> replaceAlias(g, aliasNodes).references).filter(_._2.nonEmpty)
    private val aggDemands: Seq[AggDemand] = distinctAggs.map { ae =>
      val fnRefs = replaceAlias(ae.aggregateFunction, aliasNodes).references
      val filterRefs = ae.filter.map(f => replaceAlias(f, aliasNodes).references)
        .getOrElse(AttributeSet.empty)
      AggDemand(ae, fnRefs, filterRefs)
    }

    private def canSplitAt(j: Join, parentKeys: Seq[Expression]): Boolean = {
      val jOut = j.outputSet
      val lOut = j.left.outputSet
      val rOut = j.right.outputSet
      def fitsOneSide(refs: AttributeSet): Boolean = refs.subsetOf(lOut) || refs.subsetOf(rOut)
      parentKeys.forall(k => fitsOneSide(k.references)) &&
        refGroups.forall { case (_, refs) => !refs.subsetOf(jOut) || fitsOneSide(refs) } &&
        aggDemands.forall { d =>
          (d.fnRefs.isEmpty || !d.fnRefs.subsetOf(jOut) || fitsOneSide(d.fnRefs)) &&
            (d.filterRefs.isEmpty || !d.filterRefs.subsetOf(jOut) || fitsOneSide(d.filterRefs))
        }
    }

    def run(): Option[LogicalPlan] =
      pushIntoJoin(topJoin, Nil, shuffleDepth = 0).map(rewriteFinalAggregate)

    // --- Step 2: Join-tree descent ---

    private def pushSubtree(
        plan: LogicalPlan,
        otherSide: LogicalPlan,
        parentKeys: Seq[Expression],
        shuffleDepth: Int,
        canStopHere: Boolean,
        isInnerShuffleJoin: Boolean): Option[PushResult] = {
      if (guard.isProtected(plan)) {
        None
      } else {
        pushIntoJoin(plan, parentKeys, shuffleDepth)
          .orElse(Option.when(canStopHere)(
            tryPushNode(plan, otherSide, parentKeys,
              isTopShuffleLevel = shuffleDepth == 1, isInnerShuffleJoin)).flatten)
      }
    }

    private def pushIntoJoin(
        plan: LogicalPlan,
        parentKeys: Seq[Expression],
        shuffleDepth: Int): Option[PushResult] = {
      val (innerProjOpt, j) = plan match {
        case JoinWithOptionalProject(projOpt, join)
            if projOpt.forall(_.forall(_.isInstanceOf[Attribute])) =>
          (projOpt, join)
        case _ => return None
      }
      val keyPairs = extractEquiJoinKeys(j).getOrElse(return None)
      if (!canSplitAt(j, parentKeys)) {
        return None
      }
      val isShuffleJoin = getQualifiedBroadcastBuildSide(j, conf).isEmpty
      val isInnerShuffleJoin = isShuffleJoin && j.joinType == Inner
      val isBoundary = isShuffleJoin || isExpandingJoin(j)
      val (allowLeft, allowRight) = allowedSides(j, isBoundary, conf)
      if (!allowLeft && !allowRight) {
        return None
      }
      val (lParentKeys, rParentKeys) =
        parentKeys.partition(_.references.subsetOf(j.left.outputSet))
      val nextDepth = if (isBoundary) shuffleDepth + 1 else shuffleDepth
      val resL = Option.when(allowLeft)(
        pushSubtree(j.left, j.right, lParentKeys ++ keyPairs.map(_.left),
          nextDepth, isBoundary, isInnerShuffleJoin)).flatten
      val resR = Option.when(allowRight)(
        pushSubtree(j.right, j.left, rParentKeys ++ keyPairs.map(_.right),
          nextDepth, isBoundary, isInnerShuffleJoin)).flatten
      val wrapperAttrs = innerProjOpt.map(_.map(_.asInstanceOf[Attribute]))
      rebuildJoin(j, wrapperAttrs, keyPairs, resL, resR)
    }

    private def rebuildJoin(
        j: Join,
        wrapperAttrs: Option[Seq[Attribute]],
        keyPairs: Seq[EquiKeyPair],
        resL: Option[PushResult],
        resR: Option[PushResult]): Option[PushResult] = {
      guard.safeRebuildJoin(j, resL, resR) { (optL, optR) =>
        val rL = optL.getOrElse(PushResult(j.left))
        val rR = optR.getOrElse(PushResult(j.right))
        val rewritten = keyPairs.map { pair =>
          val newL = rL.keyRewrites.getOrElse(pair.left.canonicalized, pair.left)
          val newR = rR.keyRewrites.getOrElse(pair.right.canonicalized, pair.right)
          (pair, newL, newR)
        }
        val changed = rewritten.exists { case (p, l, r) => (l ne p.left) || (r ne p.right) }
        val newCond = if (!changed) {
          j.condition
        } else {
          rewritten.map { case (p, l, r) => p.toCondition(l, r) }.reduceLeftOption(And)
        }
        val newJoin = j.copy(left = rL.plan, right = rR.plan, condition = newCond)
        val outPlan = wrapperAttrs match {
          case Some(origAttrs) =>
            val extra = newJoin.output.filterNot(j.outputSet.contains)
            val kept =
              (origAttrs.filter(newJoin.outputSet.contains) ++ extra).distinctBy(_.exprId)
            if (kept == newJoin.output) newJoin else Project(kept, newJoin)
          case None => newJoin
        }
        (newJoin, PushResult(
          plan = outPlan,
          keyRewrites = rL.keyRewrites ++ rR.keyRewrites,
          pushedBuffers = rL.pushedBuffers ++ rR.pushedBuffers,
          mults = rL.mults ++ rR.mults))
      }
    }

    // --- Step 3: Node materialization ---

    private def tryPushNode(
        plan: LogicalPlan,
        otherSide: LogicalPlan,
        joinKeys: Seq[Expression],
        isTopShuffleLevel: Boolean,
        isInnerShuffleJoin: Boolean): Option[PushResult] = {
      val out = plan.outputSet
      val ownedDemands = aggDemands.filter(_.isOwnedBy(out))
      // Every owned aggregate's filter must either lie completely on this side or be disjoint
      // from it (evaluated post-join).
      if (!ownedDemands.forall(d =>
          d.filterRefs.isEmpty || d.filterRefs.subsetOf(out) ||
            d.filterRefs.intersect(out).isEmpty)) {
        return None
      }
      // Attributes referenced by filters evaluated post-join on other-side aggregates must stay
      // in this node's grouping keys so the outer Aggregate can still evaluate those filters.
      // Reject non-exact key types (e.g. Float/Double `-0.0` vs `0.0` or non-binary collations)
      // because pre-grouping would normalize values before the post-join FILTER observes them.
      val outerFilterAttrs = aggDemands.collect {
        case d if !d.isOwnedBy(out) && d.filterRefs.nonEmpty && d.filterRefs.subsetOf(out) =>
          d.ae.filter.get.references.toSeq
      }.flatten.distinctBy(_.exprId)
      if (!outerFilterAttrs.forall(a => hasExactKeyRepresentation(a.dataType))) {
        return None
      }
      val baseGroup = refGroups.collect { case (g, refs) if refs.subsetOf(out) => g }
      val planGroup = (baseGroup ++ outerFilterAttrs).distinctBy(_.exprId)
      val planAggSpecs = ownedDemands.map { d =>
        val filterOnSide = d.filterRefs.nonEmpty && d.filterRefs.subsetOf(out)
        val pushedFilter = if (filterOnSide) d.ae.filter else None
        val keepOuterFilter = d.ae.filter.isDefined && !filterOnSide
        (d.ae, pushedFilter, keepOuterFilter)
      }
      val neededSet = AttributeSet(
        planGroup ++ planAggSpecs.flatMap { case (ae, pushedFilter, _) =>
          ae.aggregateFunction.references.toSeq ++ pushedFilter.toSeq.flatMap(_.references)
        })
      val neededAliases = topProjList.collect {
        case a: Alias if neededSet.contains(a.toAttribute) => a
      }
      if (!joinKeys.forall(canPushUnconditionally) ||
          !neededAliases.forall(a => canPushUnconditionally(a.child)) ||
          !planAggSpecs.forall { case (ae, pushedFilter, _) =>
            ae.aggregateFunction.children.forall(canPushUnconditionally) &&
              pushedFilter.forall(f => canPushUnconditionally(replaceAlias(f, aliasNodes)))
          }) {
        return None
      }
      val keyPlan = resolveJoinKeys(joinKeys, planGroup, neededAliases)
      val partialFns = planAggSpecs.map { case (ae, pushedFilter, keepOuterFilter) =>
        (ae, ae.aggregateFunction.asInstanceOf[SplittableAggregate].partialAggregateFunction,
          pushedFilter, keepOuterFilter)
      }
      val bufAttrs = partialFns.flatMap { case (_, fn, _, _) => fn.aggBufferAttributes }
      val ownedKeys = ownedDemands.map(_.ae.canonicalized).toSet
      val hasOtherSideMult = totalMultAggKeys.exists(!ownedKeys.contains(_))
      val isPureOppositeCount = planAggSpecs.isEmpty && hasOtherSideMult
      // Without CBO stats:
      //  - At ratio == 1.0: allow same-side/DISTINCT at any shuffle depth, and opposite-side
      //    `PartialCount` only at the top shuffle boundary (preventing inner PK tables from
      //    wasting CPU on unreduced multiplicity counts).
      //  - At ratio < 1.0: reject no-stats pushes except small asymmetric leaf `PartialCount`
      //    when adaptive partial aggregation is enabled (e.g. TPC-DS Q24a/Q24b).
      val allowNoStatsAtOne = !isPureOppositeCount || isTopShuffleLevel
      val allowNoStatsFallback =
        isPureOppositeCount && canSpeculateSmallCount(plan, otherSide, isInnerShuffleJoin, conf)
      if (!Aggregate.supportsHashAggregate(bufAttrs, keyPlan.groupingAttrs) ||
          !shouldPush(plan, keyPlan.cboGroupingExps, conf,
            allowNoStatsAtOne = allowNoStatsAtOne,
            allowNoStatsFallback = allowNoStatsFallback)) {
        return None
      }
      Some(buildPartialAggregate(plan, keyPlan, partialFns, neededAliases))
    }

    private def resolveJoinKeys(
        joinKeys: Seq[Expression],
        planGroup: Seq[Attribute],
        neededAliases: Seq[Alias]): JoinKeyPlan = {
      val groupSet = AttributeSet(planGroup)
      val availableAttrs = groupSet ++ AttributeSet(joinKeys.collect { case a: Attribute => a })
      val groupingAliases = neededAliases.filter(a => groupSet.contains(a.toAttribute))
      val pulled = mutable.LinkedHashMap.empty[Expression, Alias]
      val rewrites = mutable.HashMap.empty[Expression, Expression]
      val keyAttrs = mutable.ArrayBuffer.empty[Attribute]
      val cboKeys = mutable.ArrayBuffer.empty[Expression]

      joinKeys.foreach {
        case a: Attribute =>
          keyAttrs += a
          cboKeys += a
        case expr =>
          // Tier 1: reuse an identical grouping alias already emitted by this node.
          val matched = groupingAliases.find { a =>
            a.child.semanticEquals(expr) && a.dataType == expr.dataType
          }
          matched match {
            case Some(alias) =>
              rewrites.put(expr.canonicalized, alias.toAttribute)
            case None if canKeepJoinKeyOnJoin(expr, availableAttrs) =>
              // Tier 2: join can evaluate `expr` directly from attributes already grouped on.
            case None =>
              // Tier 3: evaluate `expr` once below PartialAggregate and rewrite join.
              val alias = pulled.getOrElseUpdate(expr.canonicalized, Alias(expr, "_pullout")())
              rewrites.put(expr.canonicalized, alias.toAttribute)
              keyAttrs += alias.toAttribute
              cboKeys += expr
          }
      }
      val unwrappedGroup = planGroup.map(g => aliasNodes.get(g).map(_.child).getOrElse(g))
      JoinKeyPlan(
        groupingAttrs = (keyAttrs ++ planGroup).distinctBy(_.exprId).toSeq,
        cboGroupingExps = ExpressionSet(cboKeys.toSeq ++ unwrappedGroup),
        keyRewrites = rewrites.toMap,
        pulledAliases = pulled.values.toSeq)
    }

    private def buildPartialAggregate(
        plan: LogicalPlan,
        keyPlan: JoinKeyPlan,
        partialFns: Seq[(AggregateExpression, DeclarativeAggregate, Option[Expression], Boolean)],
        neededAliases: Seq[Alias]): PushResult = {
      val aggEntries = partialFns.map { case (ae, targetFn, pushedFilter, keepOuterFilter) =>
        (ae.canonicalized,
          ae.copy(aggregateFunction = targetFn, mode = Partial, filter = pushedFilter),
          targetFn.aggBufferAttributes.map(_.newInstance()),
          keepOuterFilter)
      }
      // Locality Theorem of Multiplicity: emit `partial_count(1)` iff any aggregate outside
      // this node needs row multiplicity.
      val ownedKeys = aggEntries.map(_._1).toSet
      val multAggOpt = Option.when(totalMultAggKeys.exists(!ownedKeys.contains(_))) {
        val countOne = Count(Literal(1))
        (AggregateExpression(countOne, Partial, isDistinct = false),
          countOne.aggBufferAttributes.head.newInstance())
      }
      val ownMultOpt = multAggOpt.map(_._2)
      val partialAggs = aggEntries.map(_._2) ++ multAggOpt.map(_._1)
      val allBuffers = aggEntries.flatMap(_._3) ++ ownMultOpt
      val required = AttributeSet(keyPlan.groupingAttrs ++ partialAggs)
      val childProj = (neededAliases.filter(a => required.contains(a.toAttribute)) ++
        plan.output.filter(required.contains) ++
        keyPlan.pulledAliases).distinctBy(_.exprId)
      val pa = PartialAggregate(
        keyPlan.groupingAttrs, partialAggs, allBuffers, collapseTopProject(childProj, plan))
      PushResult(
        plan = pa,
        keyRewrites = keyPlan.keyRewrites,
        pushedBuffers = aggEntries.map { case (k, _, bufs, keepOuterFilter) =>
          k -> PushedBuffer(bufs, ownMultOpt, keepOuterFilter)
        }.toMap,
        mults = ownMultOpt.toSeq)
    }

    // --- Step 4: Final Aggregate rewrite ---

    private def rewriteFinalAggregate(res: PushResult): Aggregate = {
      // Rewrite each `AggregateExpression` occurrence individually so duplicate expressions keep
      // their own `resultId`, `origin`, and tags (e.g. `AVG` vs `MEAN` aliases) while sharing
      // the same pushed partial buffer.
      val newAggExprs = agg.aggregateExpressions.map { expr =>
        expr.transformDown {
          case ae: AggregateExpression =>
            val key = ae.canonicalized
            val fn = ae.aggregateFunction.asInstanceOf[SplittableAggregate]
            val pushed = res.pushedBuffers.get(key)
            val otherMults =
              res.mults.filterNot(m => pushed.flatMap(_.ownMult).exists(_.exprId == m.exprId))
            val mergedFn = fn.mergeScaled(pushed.map(_.attrs), otherMults)
            val outFilter = pushed match {
              case Some(pb) if !pb.keepOuterFilter => None
              case _ => ae.filter
            }
            val rewritten = CurrentOrigin.withOrigin(ae.origin) {
              ae.copy(aggregateFunction = mergedFn, mode = Complete, filter = outFilter)
            }
            rewritten.copyTagsFrom(ae)
            rewritten
        }.asInstanceOf[NamedExpression]
      }
      val aggRefs = AttributeSet(agg.groupingExpressions ++ newAggExprs)
      val missingTopAliases = topProjList.collect {
        case a: Alias if !res.plan.outputSet.contains(a.toAttribute) &&
          aggRefs.contains(a.toAttribute) => a
      }
      val mergeProj =
        (res.plan.output.filter(aggRefs.contains) ++ missingTopAliases).distinctBy(_.exprId)
      agg.copy(
        aggregateExpressions = newAggExprs,
        child = collapseTopProject(mergeProj, res.plan))
    }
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

  /**
   * Whether `expr` can be evaluated safely on every row of a pushed join side before the join
   * filters rows out. Delegates to [[ExprUtils.canEvaluateUnconditionally]] with rule-local
   * non-throwing operators that must not enter global `Expression.isTotal` (where
   * `ConstantPropagation` / `InferFiltersFromConstraints` also require equality-substitution
   * semantics).
   */
  private def canPushUnconditionally(expr: Expression): Boolean =
    ExprUtils.canEvaluateUnconditionally(expr, isRuleLocalNoThrow)

  private def isRuleLocalNoThrow(expr: Expression): Boolean = expr match {
    case _: If | _: CaseWhen | _: Upper | _: Lower => true
    case UnscaledValue(child) => child.dataType match {
      case DecimalType.Fixed(p, s) => s >= 0 && p <= Decimal.MAX_LONG_DIGITS
      case _ => false
    }
    case Divide(l, Literal(d: Double, DoubleType), _) if l.dataType == DoubleType => d != 0.0
    case b: BinaryArithmetic => (b.left.dataType, b.right.dataType, b.dataType) match {
      case (DecimalType.Fixed(p1, s1), DecimalType.Fixed(p2, s2), DecimalType.Fixed(outP, outS))
          if s1 >= 0 && s2 >= 0 && outS >= 0 =>
        val (i1, i2, outInt) = (p1 - s1, p2 - s2, outP - outS)
        b match {
          case _: Add | _: Subtract => outInt >= math.max(i1, i2) + 1
          case _: Multiply => outInt >= i1 + i2 + (if (outS < s1 + s2) 1 else 0)
          case Divide(_, Literal(d: Decimal, _), _) if !d.isZero =>
            val divScale = if (d.abs >= Decimal.ONE) 0 else s2
            outInt >= i1 + divScale + (if (outS < s1 - divScale) 1 else 0)
          case _ => false
        }
      case _ => false
    }
    case _ => false
  }
}
