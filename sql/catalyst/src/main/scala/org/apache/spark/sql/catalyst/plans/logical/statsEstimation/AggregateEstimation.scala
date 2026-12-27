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

package org.apache.spark.sql.catalyst.plans.logical.statsEstimation

import java.util.IdentityHashMap

import scala.collection.mutable

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeMap, AttributeReference, Expression, ExprId, IntegerLiteral, KnownFloatingPointNormalized}
import org.apache.spark.sql.catalyst.planning.ExtractAllEquiJoinKeys
import org.apache.spark.sql.catalyst.plans.{Cross, FullOuter, Inner, LeftExistence, LeftOuter, LeftSingle, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.util.CharVarcharUtils


object AggregateEstimation {
  import EstimationUtils._

  /**
   * Estimate the number of output rows based on column stats of group-by columns, and propagate
   * column stats for aggregate expressions.
   */
  def estimate(agg: Aggregate): Option[Statistics] = {
    val childStats = agg.child.stats
    // Check if we have column stats for all group-by columns.
    val colStatsExist = agg.groupingExpressions.forall { e =>
      e.isInstanceOf[Attribute] &&
        childStats.attributeStats.get(e.asInstanceOf[Attribute]).exists(_.hasCountStats)
    }
    if (rowCountsExist(agg.child) && colStatsExist) {
      // Multiply distinct counts of group-by columns. This is an upper bound, which assumes
      // the data contains all combinations of distinct values of group-by columns.
      var outputRows: BigInt = agg.groupingExpressions.foldLeft(BigInt(1))(
        (res, expr) => {
          val columnStat = childStats.attributeStats(expr.asInstanceOf[Attribute])
          val distinctCount = columnStat.distinctCount.get
          val distinctValue: BigInt = if (columnStat.nullCount.get > 0) {
            distinctCount + 1
          } else {
            distinctCount
          }
          res * distinctValue
        })

      outputRows = if (agg.groupingExpressions.isEmpty) {
        // If there's no group-by columns, the output is a single row containing values of aggregate
        // functions: aggregated results for non-empty input or initial values for empty input.
        1
      } else {
        // Here we set another upper bound for the number of output rows: it must not be larger than
        // child's number of rows.
        outputRows.min(childStats.rowCount.get)
      }

      val aliasStats = EstimationUtils.getAliasStats(
        agg.expressions, childStats.attributeStats, outputRows)

      val outputAttrStats = getOutputMap(
        AttributeMap(childStats.attributeStats.toSeq ++ aliasStats), agg.output)
      Some(Statistics(
        sizeInBytes = getOutputSize(agg.output, outputRows, outputAttrStats),
        rowCount = Some(outputRows),
        attributeStats = outputAttrStats))
    } else {
      None
    }
  }

  /**
   * Whether `join`'s estimated row count is a Cartesian fallback (`leftRows * rightRows`) caused
   * by missing join-key stats or non-equi predicates rather than a genuine cardinality estimate.
   */
  private[sql] def isCartesianFallbackJoin(join: Join): Boolean = join.joinType match {
    case Inner | Cross | LeftOuter | RightOuter | FullOuter =>
      val lStats = join.left.stats
      val rStats = join.right.stats
      (lStats.rowCount, rStats.rowCount, join.stats.rowCount) match {
        case (Some(lRows), Some(rRows), Some(jRows))
            if lRows > 1 && rRows > 1 && jRows >= lRows * rRows =>
          join match {
            case ExtractAllEquiJoinKeys(_, leftKeys, rightKeys, _, _, left, right, _) =>
              val strippedL = leftKeys.map(CharVarcharUtils.stripCastToPlainString)
              val strippedR = rightKeys.map(CharVarcharUtils.stripCastToPlainString)
              val hasKeyStats = strippedL.zip(strippedR).exists {
                case (lk: AttributeReference, rk: AttributeReference) =>
                  lStats.attributeStats.get(lk).exists(_.hasCountStats) &&
                    rStats.attributeStats.get(rk).exists(_.hasCountStats)
                case _ => false
              }
              !hasKeyStats &&
                !left.distinctKeys.exists(_.subsetOf(DistinctKeyVisitor.joinKeySet(leftKeys))) &&
                !right.distinctKeys.exists(_.subsetOf(DistinctKeyVisitor.joinKeySet(rightKeys)))
            case _ => join.condition.isDefined
          }
        case _ => false
      }
    case _ => false
  }

  /**
   * Whether `plan`'s `stats.rowCount` depends on an unestimated Cartesian fallback product
   * (either a fallback `Join` or another multi-child operator falling through to
   * `BasicStatsPlanVisitor.default`, such as `AsOfJoin` or `UnionLoop`).
   */
  private[sql] def hasCartesianFallbackRowCount(plan: LogicalPlan): Boolean = plan match {
    case Join(left, _, LeftExistence(_) | LeftSingle, _, _) => hasCartesianFallbackRowCount(left)
    case j: Join =>
      isCartesianFallbackJoin(j) ||
        hasCartesianFallbackRowCount(j.left) ||
        hasCartesianFallbackRowCount(j.right)
    case u: Union => u.children.exists(hasCartesianFallbackRowCount)
    case i: Intersect =>
      val chosen = if (i.left.stats.sizeInBytes < i.right.stats.sizeInBytes) i.left else i.right
      hasCartesianFallbackRowCount(chosen)
    case e: Except => hasCartesianFallbackRowCount(e.left)
    case w: WithCTE => hasCartesianFallbackRowCount(w.plan)
    case Aggregate(Nil, _, _, _) => false
    case LocalLimit(IntegerLiteral(n), _) if n <= 0 => false
    case GlobalLimit(IntegerLiteral(n), _) if n <= 0 => false
    case Tail(IntegerLiteral(n), _) if n <= 0 => false
    case u: UnaryNode => hasCartesianFallbackRowCount(u.child)
    case _: LeafNode => false
    case other =>
      // Any remaining multi-child operator (e.g. AsOfJoin, UnionLoop, Zip, CoGroup) falls through
      // to `BasicStatsPlanVisitor.default`, which multiplies children's positive row counts.
      val childRowCounts = other.children.flatMap(_.stats.rowCount)
      (childRowCounts.count(_ > 1) >= 2 && other.stats.rowCount.isDefined) ||
        other.children.exists(hasCartesianFallbackRowCount)
  }

  /**
   * Estimates the group reduction ratio (`estimatedGroups / inputRows`, in `(0.0, 1.0]`) for
   * grouping `plan` by `groupingExps`. Resolves single-reference expressions to their originating
   * relation (applying Yao's occupancy formula for unconstrained filtered subtrees while
   * preserving directly constrained `Filter`/`Join` column statistics), marks equivalent inner
   * equi-join keys across joined origins, combines same-origin columns with exponential
   * correlation backoff (`d_0 * d_1^(1/2) * d_2^(1/4) * ...`, capped by origin branch rows), and
   * multiplies distinct joined origins independently.
   */
  private[sql] def estimateGroupReductionRatio(
      plan: LogicalPlan,
      groupingExps: Seq[Expression]): Option[Double] = {
    if (hasCartesianFallbackRowCount(plan)) {
      return None
    }
    plan.stats.rowCount match {
      case None => None
      case Some(rows) if rows <= 1 => Some(1.0)
      case Some(rows) if !rows.toDouble.isFinite => None
      case Some(rows) =>
        val rowsDouble = rows.toDouble
        val collector = new OriginNdvCollector(rowsDouble)
        Option.when(groupingExps.forall(collector.recordExpr(_, plan, rowsDouble))) {
          collector.reductionRatio
        }
    }
  }

  /**
   * Lower-bound uniqueness check using only injective grouping expressions (bare attributes and
   * lossless scan/normalization wrappers such as CHAR `readSidePadding`) whose column stats are
   * available. Returns `None` when no injective expression can be estimated (e.g. non-injective
   * transforms like `id % 5` or `IF(...)`, or missing stats).
   */
  private[sql] def estimateInjectiveReductionRatio(
      plan: LogicalPlan,
      groupingExps: Seq[Expression]): Option[Double] = {
    if (hasCartesianFallbackRowCount(plan)) {
      return None
    }
    plan.stats.rowCount match {
      case None => None
      case Some(rows) if rows <= 1 => Some(1.0)
      case Some(rows) if !rows.toDouble.isFinite => None
      case Some(rows) =>
        val rowsDouble = rows.toDouble
        val collector = new OriginNdvCollector(rowsDouble)
        groupingExps.foreach(collector.recordExpr(_, plan, rowsDouble, injectiveOnly = true))
        Option.when(collector.hasResolvedOrigins)(collector.reductionRatio)
    }
  }

  private def isInjective(expr: Expression): Boolean = expr match {
    case _: Attribute => true
    case Alias(child, _) => isInjective(child)
    case KnownFloatingPointNormalized(child) => isInjective(child)
    case CharVarcharUtils.ReadSidePaddingOrCheck(child, _, _) => isInjective(child)
    case e =>
      val stripped = CharVarcharUtils.stripCastToPlainString(e)
      (stripped ne e) && isInjective(stripped)
  }

  private final class OriginNdvCollector(rowCount: Double) {
    // Maps each leaf origin to (originExprId -> (expectedNdv, alreadyCounted)).
    private val originIndex =
      new IdentityHashMap[LogicalPlan, mutable.HashMap[ExprId, (Double, Boolean)]]()
    private val originMaxRows = new IdentityHashMap[LogicalPlan, Double]()
    private val byOrigin =
      mutable.ArrayBuffer.empty[(LogicalPlan, mutable.HashMap[ExprId, (Double, Boolean)])]

    def hasResolvedOrigins: Boolean = byOrigin.nonEmpty

    private def statNdv(stat: ColumnStat): Option[BigInt] =
      stat.distinctCount.map(dc => if (stat.nullCount.exists(_ > 0)) dc + 1 else dc)

    private def yaoScale(originRows: Double, originNdv: Double, sampleRows: Double): Double = {
      val d0 = originNdv.min(originRows)
      if (sampleRows < originRows && d0 > 1.0 && d0 < originRows) {
        -d0 * math.expm1((originRows / d0) * math.log1p(-sampleRows / originRows))
      } else {
        d0.min(sampleRows)
      }
    }

    private def recordOrigin(
        origin: LogicalPlan,
        exprId: ExprId,
        ndv: Double,
        branchMaxRows: Double,
        alreadyCounted: Boolean): Unit = {
      var m = originIndex.get(origin)
      if (m == null) {
        m = mutable.HashMap.empty[ExprId, (Double, Boolean)]
        originIndex.put(origin, m)
        byOrigin += (origin -> m)
      }
      m(exprId) = m.get(exprId) match {
        case Some((prevD, prevCounted)) => (prevD.min(ndv), prevCounted && alreadyCounted)
        case None => (ndv, alreadyCounted)
      }
      val originRowsCap = origin.stats.rowCount
        .filter(_.toDouble.isFinite)
        .map(r => math.min(branchMaxRows, r.toDouble))
        .getOrElse(branchMaxRows)
      val prevMax = Option(originMaxRows.get(origin)).getOrElse(rowCount)
      originMaxRows.put(origin, math.min(prevMax, originRowsCap))
    }

    def recordExpr(
        expr: Expression,
        p: LogicalPlan,
        branchMaxRows: Double,
        alreadyCounted: Boolean = false,
        injectiveOnly: Boolean = false): Boolean = {
      resolveOrigin(expr, p, branchMaxRows, alreadyCounted, injectiveOnly) match {
        case Some(Some((origin, exprId, ndv, maxRows))) =>
          recordOrigin(origin, exprId, ndv, maxRows, alreadyCounted)
          true
        case Some(None) => true
        case None => false
      }
    }

    private def resolveOrigin(
        expr: Expression,
        p: LogicalPlan,
        branchMaxRows: Double,
        alreadyCounted: Boolean,
        injectiveOnly: Boolean): Option[Option[(LogicalPlan, ExprId, Double, Double)]] =
      expr match {
        case e if e.deterministic && e.references.isEmpty => Some(None)
        case e if injectiveOnly && !isInjective(e) => None
        case e if e.deterministic && e.references.size == 1 =>
          val attr = e.references.head
          val nextMaxRows = p.stats.rowCount
            .filter(r => r > 0 && r.toDouble.isFinite)
            .fold(branchMaxRows)(r => math.min(branchMaxRows, r.toDouble))
          val localStat = p.stats.attributeStats.get(attr)
          val localNdv = localStat.flatMap(statNdv).map(_.toDouble)
          // Use `p`'s updated `ColumnStat` when `p` directly constrained `attr` (via a Filter
          // predicate, Join condition, or outer-join null padding), avoiding naive linear
          // row-ratio scaling (`updateStat`) applied to unconstrained columns.
          val useLocalNdv = p match {
            case Filter(cond, _) => cond.references.contains(attr)
            case j: Join =>
              j.condition.exists(_.references.contains(attr)) ||
                (j.joinType match {
                  case LeftOuter =>
                    j.right.outputSet.contains(attr) &&
                      localStat.exists(_.distinctCount.contains(BigInt(0)))
                  case RightOuter =>
                    j.left.outputSet.contains(attr) &&
                      localStat.exists(_.distinctCount.contains(BigInt(0)))
                  case FullOuter => true
                  case _ => false
                })
            case _ => false
          }
          p match {
            case j: Join if !alreadyCounted && j.joinType == Inner &&
                (j.left.outputSet.contains(attr) || j.right.outputSet.contains(attr)) =>
              val fromLeft = j.left.outputSet.contains(attr)
              val otherSide = if (fromLeft) j.right else j.left
              recordEquivalentJoinKeys(j, attr, fromLeft, otherSide, nextMaxRows, injectiveOnly)
            case _ =>
          }
          var blockedNonInjectiveAlias = false
          val fromChild = p match {
            case Project(projList, child) =>
              projList.collectFirst { case a: Alias if a.exprId == attr.exprId => a.child } match {
                case Some(aliasChild) if injectiveOnly && !isInjective(aliasChild) =>
                  blockedNonInjectiveAlias = true
                  None
                case Some(aliasChild) =>
                  Some(resolveOrigin(aliasChild, child, nextMaxRows, alreadyCounted, injectiveOnly))
                case None =>
                  Option.when(child.outputSet.contains(attr))(
                    resolveOrigin(attr, child, nextMaxRows, alreadyCounted, injectiveOnly))
              }
            case Filter(_, child) =>
              Some(resolveOrigin(attr, child, nextMaxRows, alreadyCounted, injectiveOnly))
            case pa: PartialAggregate =>
              Some(resolveOrigin(attr, pa.child, nextMaxRows, alreadyCounted, injectiveOnly))
            case j: Join if j.left.outputSet.contains(attr) =>
              Some(resolveOrigin(attr, j.left, nextMaxRows, alreadyCounted, injectiveOnly))
            case j: Join if j.right.outputSet.contains(attr) =>
              Some(resolveOrigin(attr, j.right, nextMaxRows, alreadyCounted, injectiveOnly))
            case _ => None
          }
          if (blockedNonInjectiveAlias) {
            return None
          }
          fromChild match {
            case Some(Some(Some((origin, originExprId, childNdv, childMax)))) =>
              val ndv = if (useLocalNdv) localNdv.getOrElse(childNdv) else childNdv
              Some(Some((origin, originExprId, ndv, childMax)))
            case Some(Some(None)) => Some(None)
            case _ =>
              localNdv.map { ndv =>
                val scaled = p.stats.rowCount
                  .filter(r => r > 0 && r.toDouble.isFinite)
                  .map(r => yaoScale(r.toDouble, ndv, nextMaxRows))
                  .getOrElse(ndv)
                Some((p, attr.exprId, scaled, nextMaxRows))
              }
          }
        case _ => None
      }

    private def recordEquivalentJoinKeys(
        join: Join,
        attr: Attribute,
        fromLeft: Boolean,
        otherSide: LogicalPlan,
        nextMaxRows: Double,
        injectiveOnly: Boolean): Unit = join match {
      case ExtractAllEquiJoinKeys(_, lKeys, rKeys, _, _, _, _, _) =>
        lKeys.zip(rKeys).foreach {
          case (la: Attribute, ra: Attribute) =>
            val (srcKey, dstKey) = if (fromLeft) (la, ra) else (ra, la)
            if (srcKey.exprId == attr.exprId) {
              recordExpr(
                dstKey, otherSide, nextMaxRows,
                alreadyCounted = true, injectiveOnly = injectiveOnly)
            }
          case _ =>
        }
      case _ =>
    }

    def reductionRatio: Double = {
      val estGroups = byOrigin.foldLeft(1.0) { case (total, (origin, ndvs)) =>
        val sorted = ndvs.values.toSeq.sortBy(-_._1)
        val originCap = Option(originMaxRows.get(origin)).getOrElse(rowCount)
        var weight = 1.0
        var originGroups = 1.0
        sorted.foreach { case (d, alreadyCounted) =>
          if (!alreadyCounted) {
            val next = originGroups * math.pow(d.max(1.0), weight)
            originGroups = if (next.isFinite) math.min(originCap, next) else originCap
          }
          weight *= 0.5
        }
        val combined = total * originGroups
        if (combined.isFinite) math.min(rowCount, combined) else rowCount
      }
      math.min(1.0, estGroups / rowCount)
    }
  }
}
