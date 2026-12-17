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

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.catalyst.expressions.{
  Alias, Attribute, AttributeMap, AttributeSet, Expression, NamedExpression, SortOrder,
  WindowExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.optimizer.NormalizeFloatingNumbers
import org.apache.spark.sql.catalyst.plans.{
  FullOuter, InnerLike, LeftAnti, LeftExistence, LeftOuter, LeftSemi, LeftSingle, RightOuter}
import org.apache.spark.sql.catalyst.plans.physical.{
  KeyedPartitioning, Partitioning, PartitioningCollection, RangePartitioning}
import org.apache.spark.sql.catalyst.trees.MultiTransform
import org.apache.spark.sql.catalyst.trees.TreePattern.PLAN_EXPRESSION
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.execution.adaptive.{AQEShuffleReadExec, QueryStageExec}
import org.apache.spark.sql.execution.aggregate.BaseAggregateExec
import org.apache.spark.sql.execution.exchange.{
  BroadcastExchangeLike, ReusedExchangeExec, ShuffleExchangeLike}
import org.apache.spark.sql.execution.joins.BaseJoinExec
import org.apache.spark.sql.execution.window.{WindowExecBase, WindowGroupLimitExec}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, UserDefinedType}

/**
 * Tracks deterministic alias equivalences (`attr == expr`) that hold on every output row of a
 * [[SparkPlan]] so physical planning can preserve partitioning and ordering across expressions
 * pulled out into aliases before a shuffle, sort, join, or aggregate.
 *
 * For example, given `Project [c1, UPPER(c1) AS uc1]` followed by `Exchange hashpartitioning(uc1)`
 * and `SortMergeJoin [uc1], [c2]`, this tracks `uc1 -> UPPER(c1)` (and for `Project [UPPER(c1) AS
 * u1, UPPER(c1) AS u2]`, peer equivalence `u1 <-> u2`), allowing downstream projections, joins,
 * aggregates, and sorts to recognize `HashPartitioning(UPPER(c1))` and `SortOrder(UPPER(c1), ...)`
 * without introducing redundant shuffles or sorts.
 */
object OutputAliasEquivalence {

  // Cap the AST node count of any tracked equivalent expression so deeply chained projects
  // (e.g. `x2 = x1 + x1; x3 = x2 + x2; ...`) can never cause exponential expression blowup.
  private val MAX_EQUIV_EXPR_NODES = 16

  /**
   * Whether two values of `dataType` that compare/hash equal as grouping keys in an aggregate are
   * guaranteed to be bit-identical (excluding non-binary collations, floating-point types whose
   * `-0.0`/`0.0` and `NaN` bit patterns are normalized, and UDTs).
   */
  private[execution] def hasExactKeyRepresentation(dataType: DataType): Boolean = {
    UnsafeRowUtils.isBinaryStable(dataType) &&
      !NormalizeFloatingNumbers.needNormalize(dataType) &&
      !dataType.existsRecursively(_.isInstanceOf[UserDefinedType[_]])
  }

  private def nodeCountAtMost(expr: Expression, maxNodes: Int): Boolean = {
    var count = 0
    def walk(e: Expression): Boolean = {
      count += 1
      if (count > maxNodes) {
        false
      } else {
        e.children.forall(walk)
      }
    }
    walk(expr)
  }

  private def isTrackableAliasExpr(e: Expression): Boolean = {
    e.references.nonEmpty &&
      e.deterministic &&
      !e.containsPattern(PLAN_EXPRESSION) &&
      !e.exists(c => c.isInstanceOf[AggregateExpression] || c.isInstanceOf[WindowExpression]) &&
      nodeCountAtMost(e, MAX_EQUIV_EXPR_NODES)
  }

  /**
   * Returns deterministic `Attribute -> Seq[Expression]` equivalences holding on every output row
   * of `plan`, where every key and every expression reference is in `plan.outputSet` and matches
   * the key's exact `dataType`. Cached per `SparkPlan` node keyed on `aliasCandidateLimit`.
   */
  def of(plan: SparkPlan): AttributeMap[Seq[Expression]] = {
    val limit = plan.conf.getConf(SQLConf.EXPRESSION_PROJECTION_CANDIDATE_LIMIT)
    if (limit <= 0) {
      return AttributeMap.empty
    }
    val cached = plan.aliasEquivCache
    if (cached != null && cached._1 == limit) {
      return cached._2
    }
    val computed = compute(plan, limit)
    plan.aliasEquivCache = (limit, computed)
    computed
  }

  /**
   * Returns `plan.outputPartitioning` with non-`KeyedPartitioning` members expanded using
   * `OutputAliasEquivalence.of(plan)`, keeping all original partitionings first.
   */
  def effectivePartitioning(plan: SparkPlan): Partitioning = {
    val limit = plan.conf.getConf(SQLConf.EXPRESSION_PROJECTION_CANDIDATE_LIMIT)
    val base = plan.outputPartitioning
    if (limit <= 0) {
      return base
    }
    val equiv = of(plan)
    if (equiv.isEmpty) {
      base
    } else {
      expandPartitioning(base, equiv, limit)
    }
  }

  /**
   * Expands non-`KeyedPartitioning` members of `partitioning` via `equiv`, keeping originals first
   * and capping total members at `limit`.
   */
  def expandPartitioning(
      partitioning: Partitioning,
      equiv: AttributeMap[Seq[Expression]],
      limit: Int): Partitioning = {
    if (equiv.isEmpty || limit <= 0) {
      return partitioning
    }
    val members = PartitioningCollection.flatten(partitioning)
    val expanded = expandPartitionings(members, equiv, limit)
    expanded match {
      case Seq() => partitioning
      case Seq(single) => single
      case many => PartitioningCollection.fromPartitionings(many)
    }
  }

  /**
   * Returns only the newly expanded non-`KeyedPartitioning` alternatives generated from
   * `partitionings` via `equiv` (excluding the original members), deduplicated and capped at
   * `limit`.
   */
  def expandedPartitioningAlternatives(
      partitionings: Seq[Partitioning],
      equiv: AttributeMap[Seq[Expression]],
      limit: Int): Seq[Partitioning] = {
    if (equiv.isEmpty || limit <= 0) {
      return Nil
    }
    val seen = mutable.Set.empty[Any]
    def dedupKey(p: Partitioning): Any = p match {
      case e: Expression => e.canonicalized
      case other => other
    }
    partitionings.foreach(p => seen.add(dedupKey(p)))
    val result = new ArrayBuffer[Partitioning]()
    partitionings.foreach {
      case _: KeyedPartitioning =>
      case e: Expression if result.size < limit =>
        expandPartitioningExpr(e, equiv)
          .drop(1)
          .filter(alt => seen.add(dedupKey(alt.asInstanceOf[Partitioning])))
          .take(limit - result.size)
          .foreach(alt => result += alt.asInstanceOf[Partitioning])
      case _ =>
    }
    result.toList
  }

  /**
   * Expands each non-`KeyedPartitioning` member in `partitionings` via `equiv`, keeping originals
   * first, deduplicated by canonical form and capped at `limit`.
   */
  def expandPartitionings(
      partitionings: Seq[Partitioning],
      equiv: AttributeMap[Seq[Expression]],
      limit: Int): Seq[Partitioning] = {
    if (equiv.isEmpty || limit <= 0) {
      return partitionings
    }
    val seen = mutable.Set.empty[Any]
    def dedupKey(p: Partitioning): Any = p match {
      case e: Expression => e.canonicalized
      case other => other
    }
    val originals = new ArrayBuffer[Partitioning]()
    partitionings.foreach { p =>
      if (originals.size < limit && seen.add(dedupKey(p))) {
        originals += p
      }
    }
    val remaining = limit - originals.size
    if (remaining <= 0) {
      originals.toList
    } else {
      originals ++= expandedPartitioningAlternatives(partitionings, equiv, remaining)
      originals.toList
    }
  }

  /**
   * Expands each `SortOrder` in `ordering` by adding equivalent expressions from `equiv` into
   * `sameOrderExpressions`, keeping all existing expressions first and capping at `limit`.
   */
  def expandOrdering(
      ordering: Seq[SortOrder],
      equiv: AttributeMap[Seq[Expression]],
      limit: Int): Seq[SortOrder] = {
    if (ordering.isEmpty || equiv.isEmpty || limit <= 0) {
      return ordering
    }
    ordering.map { so =>
      val hasExpandable = so.children.exists {
        case a: Attribute => equiv.contains(a)
        case _ => false
      }
      if (!hasExpandable) {
        so
      } else {
        val seen = mutable.Set.empty[Expression]
        val all = new ArrayBuffer[Expression]()
        def addIfNew(e: Expression): Unit = {
          if (all.size < limit && seen.add(e.canonicalized)) {
            all += e
          }
        }
        so.children.foreach(addIfNew)
        if (all.size < limit) {
          so.children.foreach {
            case a: Attribute if all.size < limit && equiv.contains(a) =>
              equiv(a).take(limit - all.size).foreach(addIfNew)
            case _ =>
          }
        }
        val strictList = all.toList
        so.copy(child = strictList.head, sameOrderExpressions = strictList.tail)
      }
    }
  }

  /**
   * Filters `equiv` for a [[BaseAggregateExec]] so only equivalences whose replacement expressions
   * reference exclusively exact-representation grouping keys survive (preventing unsound
   * equivalences after float `-0.0`/`0.0` normalization or non-binary collation key merging).
   */
  private[execution] def filterForAggregate(
      equiv: AttributeMap[Seq[Expression]],
      groupingAttrs: AttributeSet): AttributeMap[Seq[Expression]] = {
    if (equiv.isEmpty || groupingAttrs.isEmpty) {
      return AttributeMap.empty
    }
    val exactGroupingAttrs = groupingAttrs.filter(a => hasExactKeyRepresentation(a.dataType))
    if (exactGroupingAttrs.isEmpty) {
      return AttributeMap.empty
    }
    val filtered = equiv.flatMap { case (attr, alts) =>
      val validAlts = alts.filter(_.references.subsetOf(exactGroupingAttrs))
      if (validAlts.nonEmpty) Some(attr -> validAlts) else None
    }
    AttributeMap(filtered.toSeq)
  }

  // Expands top-level key `Attribute`s of a partitioning (`HashPartitioningLike` /
  // `RangePartitioning`) via `equiv`. Expanding only direct key attributes (rather than
  // substituting inside arbitrary compound expressions like `a + b`) targets pulled-out alias keys
  // directly while avoiding combinatorial blowup on unrelated peer aliases.
  private def expandPartitioningExpr(
      expr: Expression,
      equiv: AttributeMap[Seq[Expression]]): LazyList[Expression] = expr match {
    case r: RangePartitioning =>
      if (!r.ordering.exists(so => so.child.isInstanceOf[Attribute] &&
          equiv.contains(so.child.asInstanceOf[Attribute]))) {
        LazyList(r)
      } else {
        val expandedOrders = r.ordering.map { so =>
          () => expandKeyAttr(so.child, equiv).map(c => so.copy(child = c))
        }
        MultiTransform.generateCartesianProduct(expandedOrders)
          .map(newOrders => r.copy(ordering = newOrders))
      }
    case e if e.children.nonEmpty =>
      if (!e.children.exists {
          case a: Attribute => equiv.contains(a)
          case _ => false
        }) {
        LazyList(e)
      } else {
        val expandedKeys = e.children.map(c => () => expandKeyAttr(c, equiv))
        MultiTransform.generateCartesianProduct(expandedKeys).map(e.withNewChildren)
      }
    case e =>
      LazyList(e)
  }

  private def expandKeyAttr(
      expr: Expression,
      equiv: AttributeMap[Seq[Expression]]): LazyList[Expression] = expr match {
    case a: Attribute =>
      equiv.get(a) match {
        case Some(alts) => a #:: alts.to(LazyList)
        case None => LazyList(a)
      }
    case other =>
      LazyList(other)
  }

  private def compute(plan: SparkPlan, limit: Int): AttributeMap[Seq[Expression]] = plan match {
    case ProjectExec(projectList, child) =>
      projectEquivalences(projectList, of(child), plan.outputSet, limit)

    case agg: BaseAggregateExec =>
      val groupingAttrs = AttributeSet(agg.groupingExpressions.map(_.toAttribute))
      val safeChildEquiv = filterForAggregate(of(agg.child), groupingAttrs)
      // Also require the key attribute itself to be an exact grouping key before propagating it
      // into downstream equivalences (e.g. `u1 <-> u2` where both are grouping attributes).
      val survivingChildEquiv = AttributeMap(safeChildEquiv.toSeq.filter { case (attr, _) =>
        groupingAttrs.contains(attr) && hasExactKeyRepresentation(attr.dataType)
      })
      projectEquivalences(agg.resultExpressions, survivingChildEquiv, agg.outputSet, limit)

    case j: BaseJoinExec =>
      val raw = j.joinType match {
        case _: InnerLike =>
          val leftMap = of(j.left)
          val rightMap = of(j.right)
          if (leftMap.isEmpty) {
            rightMap
          } else if (rightMap.isEmpty) {
            leftMap
          } else {
            AttributeMap(leftMap.toSeq ++ rightMap.toSeq)
          }
        case LeftOuter | LeftSemi | LeftAnti | LeftSingle | LeftExistence(_) =>
          of(j.left)
        case RightOuter =>
          of(j.right)
        case FullOuter =>
          AttributeMap.empty[Seq[Expression]]
        case _ =>
          AttributeMap.empty[Seq[Expression]]
      }
      filterToOutput(raw, j.outputSet)

    case r: ReusedExchangeExec =>
      val childEquiv = of(r.child)
      if (childEquiv.isEmpty) {
        AttributeMap.empty
      } else {
        val remapped = childEquiv.flatMap { case (attr, alts) =>
          r.updateAttr(attr) match {
            case newAttr: Attribute if r.outputSet.contains(newAttr) =>
              val newAlts = alts.map(r.updateAttr).filter { e =>
                e.references.subsetOf(r.outputSet) &&
                  e.dataType == newAttr.dataType &&
                  !e.semanticEquals(newAttr)
              }
              if (newAlts.nonEmpty) Some(newAttr -> newAlts) else None
            case _ => None
          }
        }
        AttributeMap(remapped.toSeq)
      }

    case q: QueryStageExec =>
      filterToOutput(of(q.plan), q.outputSet)

    case _: FilterExec | _: SortExec | _: ShuffleExchangeLike | _: BroadcastExchangeLike |
         _: AQEShuffleReadExec | _: WholeStageCodegenExec | _: InputAdapter |
         _: CoalesceExec | _: LocalLimitExec | _: GlobalLimitExec | _: CollectLimitExec |
         _: CollectTailExec | _: SampleExec | _: WindowExecBase | _: WindowGroupLimitExec |
         _: ColumnarToRowExec | _: RowToColumnarExec | _: CollectMetricsExec =>
      filterToOutput(of(plan.children.head), plan.outputSet)

    case _ =>
      AttributeMap.empty
  }

  private def filterToOutput(
      equiv: AttributeMap[Seq[Expression]],
      outputSet: AttributeSet): AttributeMap[Seq[Expression]] = {
    if (equiv.isEmpty) {
      return equiv
    }
    val filtered = equiv.flatMap { case (attr, alts) =>
      if (outputSet.contains(attr)) {
        val kept = alts.filter(_.references.subsetOf(outputSet))
        if (kept.nonEmpty) Some(attr -> kept) else None
      } else {
        None
      }
    }
    AttributeMap(filtered.toSeq)
  }

  private def projectEquivalences(
      outputExprs: Seq[NamedExpression],
      childEquiv: AttributeMap[Seq[Expression]],
      outputSet: AttributeSet,
      limit: Int): AttributeMap[Seq[Expression]] = {
    val builder = mutable.HashMap.empty[Attribute, ArrayBuffer[Expression]]
    val seenPerAttr = mutable.HashMap.empty[Attribute, mutable.Set[Expression]]

    def addEquiv(attr: Attribute, expr: Expression): Unit = {
      if (outputSet.contains(attr) &&
          expr.references.nonEmpty &&
          expr.references.subsetOf(outputSet) &&
          expr.dataType == attr.dataType &&
          !expr.semanticEquals(attr) &&
          nodeCountAtMost(expr, MAX_EQUIV_EXPR_NODES)) {
        val buf = builder.getOrElseUpdate(attr, new ArrayBuffer[Expression]())
        if (buf.size < limit) {
          val seen = seenPerAttr.getOrElseUpdate(attr, mutable.Set.empty[Expression])
          if (seen.add(expr.canonicalized)) {
            buf += expr
          }
        }
      }
    }

    // Build two forward lookups from `outputExprs`:
    //  - `attrRenameMap`: bare attribute pass-throughs and simple attribute aliases (`a AS b`),
    //    used to rewrite RHS expressions of `Alias(e, _)` without collapsing `e` back onto itself;
    //  - `forwardMap`: includes complex expression aliases (`e AS alias`), used when projecting
    //    existing `childEquiv` expressions into `outputSet`.
    val attrRenameMap = mutable.HashMap.empty[Attribute, Attribute]
    val forwardMap = mutable.HashMap.empty[Expression, Attribute]
    outputExprs.foreach {
      case a: Attribute =>
        attrRenameMap.put(a, a)
        forwardMap.put(a.canonicalized, a)
      case _ =>
    }
    outputExprs.foreach {
      case al @ Alias(a: Attribute, _) if a.dataType == al.dataType =>
        attrRenameMap.getOrElseUpdate(a, al.toAttribute)
        forwardMap.getOrElseUpdate(a.canonicalized, al.toAttribute)
      case al @ Alias(e, _) if isTrackableAliasExpr(e) =>
        forwardMap.getOrElseUpdate(e.canonicalized, al.toAttribute)
      case _ =>
    }

    def projectByForwardMap(expr: Expression): Option[Expression] = {
      var ok = true
      def rewrite(e: Expression): Expression = {
        if (!ok) return e
        forwardMap.get(e.canonicalized).filter(_.dataType == e.dataType) match {
          case Some(mapped) => mapped
          case None =>
            e match {
              case a: Attribute =>
                if (outputSet.contains(a)) {
                  a
                } else {
                  ok = false
                  a
                }
              case other =>
                other.mapChildren(rewrite)
            }
        }
      }
      val res = rewrite(expr)
      if (ok && res.references.subsetOf(outputSet) && nodeCountAtMost(res, MAX_EQUIV_EXPR_NODES)) {
        Some(res)
      } else {
        None
      }
    }

    def projectRhsByAttrs(expr: Expression, allowChildEquiv: Boolean): Option[Expression] = {
      var ok = true
      def rewrite(e: Expression): Expression = {
        if (!ok) return e
        e match {
          case a: Attribute =>
            attrRenameMap.get(a) match {
              case Some(mapped) => mapped
              case None if outputSet.contains(a) => a
              case None if allowChildEquiv =>
                childEquiv.get(a).flatMap { alts =>
                  alts.iterator.flatMap(projectRhsByAttrs(_, allowChildEquiv = false)).nextOption()
                } match {
                  case Some(projected) => projected
                  case None =>
                    ok = false
                    a
                }
              case None =>
                ok = false
                a
            }
          case other =>
            other.mapChildren(rewrite)
        }
      }
      val res = rewrite(expr)
      if (ok && res.references.subsetOf(outputSet) && nodeCountAtMost(res, MAX_EQUIV_EXPR_NODES)) {
        Some(res)
      } else {
        None
      }
    }

    // 1. Propagate child equivalences that remain expressible in `outputSet`.
    childEquiv.foreach { case (childAttr, childAlts) =>
      val group = (childAttr +: childAlts).flatMap(projectByForwardMap)
      val distinctGroup = {
        val seen = mutable.Set.empty[Expression]
        group.filter(e => seen.add(e.canonicalized))
      }
      if (distinctGroup.size > 1) {
        distinctGroup.foreach {
          case attr: Attribute =>
            distinctGroup.foreach(other => addEquiv(attr, other))
          case _ =>
        }
      }
    }

    // 2. Introduce new equivalences from deterministic aliases in `outputExprs`:
    //    - peer aliases (`UPPER(s) AS u1, UPPER(s) AS u2` => `u1 <-> u2`),
    //    - reverse aliases (`UPPER(s) AS uc1` with `s` in output => `uc1 -> UPPER(s)`).
    val peersByExpr = mutable.LinkedHashMap.empty[Expression, ArrayBuffer[Attribute]]
    outputExprs.foreach {
      case al @ Alias(e, _) if isTrackableAliasExpr(e) =>
        val attr = al.toAttribute
        peersByExpr.getOrElseUpdate(e.canonicalized, new ArrayBuffer[Attribute]()) += attr
        projectRhsByAttrs(e, allowChildEquiv = true).foreach { projExpr =>
          addEquiv(attr, projExpr)
          projExpr match {
            case otherAttr: Attribute => addEquiv(otherAttr, attr)
            case _ =>
          }
        }
      case _ =>
    }
    peersByExpr.valuesIterator.foreach { peers =>
      if (peers.size > 1) {
        peers.foreach { p1 =>
          peers.foreach(p2 => addEquiv(p1, p2))
        }
      }
    }

    if (builder.isEmpty) {
      AttributeMap.empty
    } else {
      AttributeMap(builder.iterator.map { case (k, v) => k -> v.toList }.toSeq)
    }
  }
}
