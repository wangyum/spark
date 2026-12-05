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

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeMap, AttributeReference, Expression, ExprId, IntegerLiteral}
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
   * relation while preserving updated `attributeStats` from intermediate `Filter`/`Join` nodes,
   * combines same-origin columns with exponential correlation backoff
   * (`d_0 * d_1^(1/2) * d_2^(1/4) * ...`, capped by origin row count), and multiplies distinct
   * joined origins independently.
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
        def statNdv(stat: ColumnStat): Option[BigInt] =
          stat.distinctCount.map(dc => if (stat.nullCount.exists(_ > 0)) dc + 1 else dc)

        def resolveOrigin(
            expr: Expression,
            p: LogicalPlan): Option[Option[(LogicalPlan, ExprId, BigInt)]] = expr match {
          case e if e.deterministic && e.references.isEmpty => Some(None)
          case e if e.deterministic && e.references.size == 1 =>
            val attr = e.references.head
            val localStat = p.stats.attributeStats.get(attr)
            val localNdv = localStat.flatMap(statNdv)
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
            val fromChild = p match {
              case Project(projList, child) =>
                projList.collectFirst { case a: Alias if a.exprId == attr.exprId => a.child }
                  .map(resolveOrigin(_, child))
                  .orElse(Option.when(child.outputSet.contains(attr))(resolveOrigin(attr, child)))
              case Filter(_, child) => Some(resolveOrigin(attr, child))
              case j: Join if j.left.outputSet.contains(attr) => Some(resolveOrigin(attr, j.left))
              case j: Join if j.right.outputSet.contains(attr) => Some(resolveOrigin(attr, j.right))
              case _ => None
            }
            fromChild match {
              case Some(Some(Some((origin, originExprId, childNdv)))) =>
                val ndv = if (useLocalNdv) localNdv.getOrElse(childNdv) else childNdv
                Some(Some((origin, originExprId, ndv)))
              case Some(Some(None)) => Some(None)
              case _ => localNdv.map(ndv => Some((p, attr.exprId, ndv)))
            }
          case _ => None
        }

        val originIndex = new IdentityHashMap[LogicalPlan, mutable.HashMap[ExprId, BigInt]]()
        val byOrigin = mutable.ArrayBuffer.empty[(LogicalPlan, mutable.HashMap[ExprId, BigInt])]
        val allEstimated = groupingExps.forall { expr =>
          resolveOrigin(expr, plan).exists {
            case None => true
            case Some((origin, exprId, originNdv)) =>
              var m = originIndex.get(origin)
              if (m == null) {
                m = mutable.HashMap.empty[ExprId, BigInt]
                originIndex.put(origin, m)
                byOrigin += (origin -> m)
              }
              m(exprId) = m.get(exprId).fold(originNdv)(_.min(originNdv))
              true
          }
        }
        if (!allEstimated) {
          None
        } else {
          val estGroups = byOrigin.foldLeft(1.0) { case (total, (origin, ndvs)) =>
            val sorted =
              ndvs.values.map(_.max(BigInt(1)).toDouble).toSeq.sorted(Ordering[Double].reverse)
            val originCap = origin.stats.rowCount
              .filter(_.toDouble.isFinite)
              .map(r => math.min(rowsDouble, r.toDouble))
              .getOrElse(rowsDouble)
            val originGroups = sorted.zipWithIndex.foldLeft(1.0) { case (acc, (d, idx)) =>
              val next = acc * math.pow(d, math.pow(0.5, idx))
              if (next.isFinite) math.min(originCap, next) else originCap
            }
            val combined = total * originGroups
            if (combined.isFinite) math.min(rowsDouble, combined) else rowsDouble
          }
          Some(math.min(1.0, estGroups / rowsDouble))
        }
    }
  }
}
