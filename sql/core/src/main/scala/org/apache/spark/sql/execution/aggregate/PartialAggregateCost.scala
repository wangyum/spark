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

package org.apache.spark.sql.execution.aggregate

import java.util.IdentityHashMap

import scala.collection.mutable

import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, AttributeReference, Expression, ExprId, IntegerLiteral}
import org.apache.spark.sql.catalyst.planning.ExtractAllEquiJoinKeys
import org.apache.spark.sql.catalyst.plans.{Cross, FullOuter, Inner, LeftExistence, LeftOuter, LeftSingle, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.BooleanType

/**
 * CBO cardinality and per-partition compaction estimators for map-side partial aggregation
 * pushdown ([[PushPartialAggregationThroughJoin]]) and physical shuffle deduplication
 * ([[InsertPartialDeduplication]]).
 */
private[sql] object PartialAggregateCost {

  private sealed trait ResolvedOrigin
  private case object ConstantOrigin extends ResolvedOrigin
  private case class ColumnOrigin(origin: LogicalPlan, exprId: ExprId, ndv: BigInt)
    extends ResolvedOrigin

  /**
   * Whether `join`'s estimated row count is a Cartesian fallback (`leftRows * rightRows`) caused
   * by missing join-key stats or non-equi predicates rather than a genuine cardinality estimate.
   */
  def isCartesianFallbackJoin(join: Join): Boolean = join.joinType match {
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
  def hasCartesianFallbackRowCount(plan: LogicalPlan): Boolean = plan match {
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
      val childRowCounts = other.children.flatMap(_.stats.rowCount)
      (childRowCounts.count(_ > 1) >= 2 && other.stats.rowCount.isDefined) ||
        other.children.exists(hasCartesianFallbackRowCount)
  }

  /**
   * Estimates the global group reduction ratio (`estimatedGroups / inputRows`, in `(0.0, 1.0]`)
   * for grouping `plan` by `groupingExps`. Resolves single-reference expressions to their
   * originating relation while preserving directly constrained `Filter`/`Join` column stats,
   * combines same-origin columns with exponential correlation backoff
   * (`d_0 * d_1^(1/2) * d_2^(1/4) * ...`, capped by origin row count), and multiplies distinct
   * joined origins independently.
   */
  def estimateGroupReductionRatio(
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
        val originIndex = new IdentityHashMap[LogicalPlan, mutable.HashMap[ExprId, BigInt]]()
        val byOrigin = mutable.ArrayBuffer.empty[(LogicalPlan, mutable.HashMap[ExprId, BigInt])]

        val allEstimated = groupingExps.forall {
          case e if e.deterministic && e.references.isEmpty => true
          case e if e.deterministic && e.references.size == 1 =>
            resolveOrigin(e, plan) match {
              case None => false
              case Some(ConstantOrigin) => true
              case Some(ColumnOrigin(origin, exprId, originNdv)) =>
                var m = originIndex.get(origin)
                if (m == null) {
                  m = mutable.HashMap.empty[ExprId, BigInt]
                  originIndex.put(origin, m)
                  byOrigin += (origin -> m)
                }
                m(exprId) = m.get(exprId).fold(originNdv)(_.min(originNdv))
                true
            }
          case _ => false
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

  private def statNdv(stat: ColumnStat): Option[BigInt] =
    stat.distinctCount.map(dc => if (stat.nullCount.exists(_ > 0)) dc + 1 else dc)

  private def capBooleanNdv(e: Expression, ndv: BigInt): BigInt =
    if (e.dataType == BooleanType) ndv.min(BigInt(if (e.nullable) 3 else 2)) else ndv

  private def isDirectlyConstrained(
      p: LogicalPlan,
      attr: Attribute,
      localStat: Option[ColumnStat]): Boolean = p match {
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

  private def addsOuterNullGroup(p: LogicalPlan, attr: Attribute): Boolean = p match {
    case Join(_, right, LeftOuter, _, _) if right.outputSet.contains(attr) =>
      right.stats.attributeStats.get(attr).exists(_.nullCount.contains(BigInt(0)))
    case Join(left, _, RightOuter, _, _) if left.outputSet.contains(attr) =>
      left.stats.attributeStats.get(attr).exists(_.nullCount.contains(BigInt(0)))
    case _ => false
  }

  /**
   * Resolves a deterministic 0- or 1-reference expression to its originating relation and NDV.
   */
  private def resolveOrigin(expr: Expression, p: LogicalPlan): Option[ResolvedOrigin] = {
    if (!expr.deterministic) {
      return None
    }
    if (expr.references.isEmpty) {
      return Some(ConstantOrigin)
    }
    if (expr.references.size != 1) {
      return None
    }
    val attr = expr.references.head
    val localStat = p.stats.attributeStats.get(attr)
    val localNdv = localStat.flatMap(statNdv)
    val childRes: Option[Option[ResolvedOrigin]] = p match {
      case Project(projList, child) =>
        projList.collectFirst { case a: Alias if a.exprId == attr.exprId => a.child }
          .map(resolveOrigin(_, child))
          .orElse(Option.when(child.outputSet.contains(attr))(resolveOrigin(attr, child)))
      case Filter(_, child) => Some(resolveOrigin(attr, child))
      case j: Join if j.left.outputSet.contains(attr) => Some(resolveOrigin(attr, j.left))
      case j: Join if j.right.outputSet.contains(attr) => Some(resolveOrigin(attr, j.right))
      case _ => None
    }
    childRes match {
      case Some(Some(ConstantOrigin)) =>
        Some(ConstantOrigin)
      case Some(Some(ColumnOrigin(origin, originExprId, childNdv))) =>
        val baseNdv = if (isDirectlyConstrained(p, attr, localStat)) {
          localNdv.getOrElse(childNdv)
        } else if (addsOuterNullGroup(p, attr)) {
          childNdv + 1
        } else {
          childNdv
        }
        Some(ColumnOrigin(origin, originExprId, capBooleanNdv(expr, baseNdv)))
      case _ =>
        localNdv.map(rawNdv => ColumnOrigin(p, attr.exprId, capBooleanNdv(expr, rawNdv)))
    }
  }

  /**
   * Converts a global group reduction ratio (`D / N`, in `(0.0, 1.0]`) to the expected
   * per-partition map-side reduction ratio across `numPartitions` partitions using the
   * without-replacement occupancy model:
   *   `r_part = P * (D / N) * (1 - (1 - 1 / P)^(N / D))`
   */
  def perPartitionReductionRatio(globalRatio: Double, numPartitions: Long): Double = {
    if (numPartitions <= 1L || globalRatio >= 1.0) {
      globalRatio
    } else {
      val p = numPartitions.toDouble
      val ratio = p * globalRatio * (-math.expm1((1.0 / globalRatio) * math.log1p(-1.0 / p)))
      if (ratio.isFinite) math.min(1.0, math.max(globalRatio, ratio)) else 1.0
    }
  }

  /**
   * Estimates the expected per-partition map-side reduction ratio for a `PartialAggregate` over
   * `plan` grouped by `groupingExps`, accounting for the estimated partition count of `plan`.
   */
  def estimatePerPartitionReductionRatio(
      plan: LogicalPlan,
      groupingExps: Seq[Expression],
      conf: SQLConf): Option[Double] = {
    estimateGroupReductionRatio(plan, groupingExps).map { globalRatio =>
      perPartitionReductionRatio(globalRatio, estimateInputPartitions(plan, conf))
    }
  }

  private def estimateInputPartitions(plan: LogicalPlan, conf: SQLConf): Long = {
    val sizeBytes = plan.stats.sizeInBytes
    if (sizeBytes <= 0) {
      return 1L
    }
    val postShuffle = plan.exists {
      case _: Join | _: Aggregate | _: Window | _: RepartitionOperation |
           _: RebalancePartitions => true
      case _ => false
    }
    val targetBytes = BigInt(
      (if (postShuffle) {
        conf.getConf(SQLConf.ADVISORY_PARTITION_SIZE_IN_BYTES)
      } else {
        conf.filesMaxPartitionBytes
      }).max(1L))
    val rawParts = ((sizeBytes + targetBytes - 1) / targetBytes).max(BigInt(1))
    val capped = if (postShuffle) {
      rawParts.min(BigInt(conf.numShufflePartitions.max(1)))
    } else {
      rawParts
    }
    capped.min(BigInt(Int.MaxValue)).toLong
  }
}
