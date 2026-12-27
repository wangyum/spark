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
import scala.jdk.CollectionConverters._

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.NormalizeFloatingNumbers
import org.apache.spark.sql.catalyst.planning.ExtractAllEquiJoinKeys
import org.apache.spark.sql.catalyst.plans.{FullOuter, Inner, LeftExistence, LeftOuter, LeftSingle, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.trees.TreePattern.LOGICAL_QUERY_STAGE
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, UnsafeRowUtils}
import org.apache.spark.sql.execution.adaptive.LogicalQueryStage
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.UserDefinedType

/**
 * Shared key-eligibility and global group-reduction estimation used by both logical partial
 * aggregation pushdown and physical pre-shuffle deduplication.
 */
private[aggregate] object PartialAggregationEstimator {

  def canGroupIdenticalRows(keys: Seq[Attribute]): Boolean =
    keys.nonEmpty && keys.forall { key =>
      val dt = key.dataType
      RowOrdering.isOrderable(dt) && UnsafeRowUtils.isBinaryStable(dt) &&
        !NormalizeFloatingNumbers.needNormalize(dt) &&
        !dt.existsRecursively(_.isInstanceOf[UserDefinedType[_]])
    }

  def isExpandingJoin(join: Join): Boolean =
    !isCartesianFallback(join) &&
      join.stats.rowCount.exists { joinCnt =>
        join.children.flatMap(_.stats.rowCount).maxOption.exists(maxCnt => joinCnt > maxCnt * 2)
      }

  private val SMALL_COUNT_BROADCAST_MULTIPLIER = 8L
  private val SMALL_COUNT_MIN_ASYMMETRY_FACTOR = 100L
  private val DEFAULT_SMALL_COUNT_BASE_BYTES = 10L * 1024 * 1024

  def shouldReduce(
      input: Option[LogicalPlan],
      keys: Seq[Attribute],
      conf: SQLConf,
      allowNoStatsFallback: Boolean = false): Boolean = {
    val ratio = conf.pushPartialAggregationThroughJoinMaxReductionRatio
    val matchingInput = input.filter(p => AttributeSet(keys).subsetOf(p.outputSet))
    if (isAlreadyUnique(matchingInput, keys)) {
      return false
    }
    val estimatedRatio = matchingInput.flatMap(estimateGroupReductionRatio(keys, _))
    if (ratio == 1.0) {
      val uniqueBand = 1.0 - conf.ndvMaxError
      estimatedRatio.forall(_ < uniqueBand)
    } else {
      estimatedRatio.map(_ <= ratio).getOrElse(allowNoStatsFallback)
    }
  }

  /**
   * Without column statistics (e.g. CBO disabled), allow opposite-side `PartialCount` only on a
   * small leaf scan joining against a much larger shuffle partner when runtime pass-through
   * (`adaptivePartialAggregation`) is enabled. A non-reducing side adds negligible work and passes
   * through at runtime, whereas a duplicating dimension (such as TPC-DS Q24a/Q24b
   * `customer_address`) avoids large join fanout and can shrink below the broadcast threshold.
   */
  def canSpeculateSmallCount(
      side: LogicalPlan,
      otherSide: LogicalPlan,
      isShuffleJoin: Boolean,
      conf: SQLConf): Boolean = {
    if (!isShuffleJoin || !conf.adaptivePartialAggregationEnabled || !isSimpleScanSubtree(side)) {
      return false
    }
    val baseThreshold =
      if (conf.autoBroadcastJoinThreshold > 0) conf.autoBroadcastJoinThreshold
      else DEFAULT_SMALL_COUNT_BASE_BYTES
    val maxSideBytes = BigInt(baseThreshold) * SMALL_COUNT_BROADCAST_MULTIPLIER
    val sideBytes = side.stats.sizeInBytes
    val otherBytes = otherSide.stats.sizeInBytes
    sideBytes > 0 && sideBytes <= maxSideBytes &&
      otherBytes >= sideBytes * SMALL_COUNT_MIN_ASYMMETRY_FACTOR
  }

  private def isSimpleScanSubtree(plan: LogicalPlan): Boolean = plan match {
    case _: LeafNode => true
    case Project(_, child) => isSimpleScanSubtree(child)
    case Filter(_, child) => isSimpleScanSubtree(child)
    case _ => false
  }

  private def isAlreadyUnique(input: Option[LogicalPlan], keys: Seq[Attribute]): Boolean = {
    val keySet = DistinctKeyVisitor.joinKeySet(keys)
    input.exists { p =>
      val unwrapped = unwrapLogicalQueryStages(p)
      p.maxRows.exists(_ <= 1L) || unwrapped.maxRows.exists(_ <= 1L) ||
        unwrapped.distinctKeys.exists(_.subsetOf(keySet)) ||
        p.stats.rowCount.exists { rows =>
          rows <= 1L || keys.exists { key =>
            p.stats.attributeStats.get(key).flatMap(_.distinctCount).exists(_ >= rows)
          }
        }
    }
  }

  /**
   * Estimates the global reduction ratio (estimated groups / input rows, capped at 1.0) of
   * grouping `rawPlan` by `groupingExprs`, or `None` if row/column statistics are unavailable or
   * poisoned by a Cartesian-fallback equi-join.
   *
   * Each grouping expression is walked back to its unscaled origin statistics and scaled with
   * Yao's occupancy formula; columns from the same leaf relation combine with exponential backoff
   * (`d_1 * d_2^(1/2) * d_3^(1/4) ...`) to account for intra-table correlation.
   */
  def estimateGroupReductionRatio(
      groupingExprs: Seq[Expression],
      rawPlan: LogicalPlan): Option[Double] = {
    if (rawPlan.stats.rowCount.exists(_ <= 1L)) {
      return Some(1.0)
    }
    // A materialized LogicalQueryStage drops column attributeStats, causing joins above it to
    // lose selectivity during AQE replanning. Unwrap LogicalQueryStages inside joins to recover
    // the pre-AQE logical statistics.
    val hasJoinOverLqs = rawPlan.containsPattern(LOGICAL_QUERY_STAGE) && rawPlan.exists {
      case j: Join => j.containsPattern(LOGICAL_QUERY_STAGE)
      case _ => false
    }
    val plan = if (hasJoinOverLqs) unwrapLogicalQueryStages(rawPlan) else rawPlan
    if (hasCartesianFallbackRowCount(plan)) {
      return None
    }

    plan.stats.rowCount.filter(_ > 1).flatMap { rows =>
      val collector = new OriginNdvCollector(rows.toDouble)
      Option.when(groupingExprs.forall(collector.recordExpr(_, plan, rows.toDouble))) {
        collector.reductionRatio
      }
    }.orElse(plan.stats.rowCount.filter(_ <= 1).map(_ => 1.0))
  }

  private final class OriginNdvCollector(rowCount: Double) {
    // Maps each leaf origin to (attrExprId -> (expectedNdv, alreadyCounted)).
    // An inner equi-join key `lk = rk` counted on one side is marked `alreadyCounted` on the
    // opposite side's origin so conditional intra-table backoff is symmetric across sides.
    private val perOriginNdvs =
      new IdentityHashMap[LogicalPlan, mutable.HashMap[ExprId, (Double, Boolean)]]()
    private val perOriginMaxRows = new IdentityHashMap[LogicalPlan, Double]()

    def recordExpr(
        expr: Expression,
        plan: LogicalPlan,
        branchMaxRows: Double,
        alreadyCounted: Boolean = false): Boolean = expr match {
      case e if e.deterministic && e.references.isEmpty => true
      case e if e.deterministic && e.references.size == 1 =>
        recordAttr(e.references.head, plan, branchMaxRows, alreadyCounted)
      case _ => false
    }

    def reductionRatio: Double = {
      val estimatedGroups = perOriginNdvs.entrySet().asScala.foldLeft(1.0) { (acc, entry) =>
        var weight = 1.0
        var combined = 1.0
        entry.getValue.values.toSeq.sortBy(-_._1).foreach { case (d, alreadyCounted) =>
          if (!alreadyCounted) {
            combined *= math.pow(d.max(1.0), weight)
          }
          weight *= 0.5
        }
        val originMaxRows = Option(perOriginMaxRows.get(entry.getKey)).getOrElse(rowCount)
        acc * combined.min(originMaxRows)
      }
      (estimatedGroups / rowCount).min(1.0)
    }

    private def recordAttr(
        attr: Attribute,
        plan: LogicalPlan,
        branchMaxRows: Double,
        alreadyCounted: Boolean): Boolean = {
      val nextMaxRows = plan.stats.rowCount.filter(_ > 0)
        .fold(branchMaxRows)(r => branchMaxRows.min(r.toDouble))
      plan match {
        case lqs: LogicalQueryStage =>
          recordAttr(attr, lqs.logicalPlan, nextMaxRows, alreadyCounted)
        case Project(projectList, child) =>
          projectList.find(_.exprId == attr.exprId) match {
            case Some(Alias(e, _)) => recordExpr(e, child, nextMaxRows, alreadyCounted)
            case _ => recordAttr(attr, child, nextMaxRows, alreadyCounted)
          }
        case Filter(cond, child) if !constrainsAttr(cond, attr) =>
          recordAttr(attr, child, nextMaxRows, alreadyCounted)
        case j @ Join(left, right, jt, _, _)
            if left.outputSet.contains(attr) || right.outputSet.contains(attr) =>
          val fromLeft = left.outputSet.contains(attr)
          val (targetSide, otherSide) = if (fromLeft) (left, right) else (right, left)
          if (!alreadyCounted && jt == Inner) {
            recordEquivalentJoinKeys(j, attr, fromLeft, otherSide, nextMaxRows)
          }
          recordAttr(attr, targetSide, nextMaxRows, alreadyCounted)
        case pa: PartialAggregate =>
          recordAttr(attr, pa.child, nextMaxRows, alreadyCounted)
        case _ =>
          recordOriginNdv(attr, plan, nextMaxRows, alreadyCounted)
      }
    }

    private def recordEquivalentJoinKeys(
        join: Join,
        attr: Attribute,
        fromLeft: Boolean,
        otherSide: LogicalPlan,
        nextMaxRows: Double): Unit = join match {
      case ExtractAllEquiJoinKeys(_, lKeys, rKeys, _, _, _, _, _) =>
        lKeys.zip(rKeys).foreach {
          case (la: Attribute, ra: Attribute) =>
            val (srcKey, dstKey) = if (fromLeft) (la, ra) else (ra, la)
            if (srcKey.exprId == attr.exprId) {
              recordAttr(dstKey, otherSide, nextMaxRows, alreadyCounted = true)
            }
          case _ =>
        }
      case _ =>
    }

    private def recordOriginNdv(
        attr: Attribute,
        plan: LogicalPlan,
        nextMaxRows: Double,
        alreadyCounted: Boolean): Boolean = {
      val ndvOpt = for {
        originRows <- plan.stats.rowCount if originRows > 0
        stat <- plan.stats.attributeStats.get(attr)
        distinctCount <- stat.distinctCount
      } yield {
        val adjusted = if (stat.nullCount.exists(_ > 0)) distinctCount + 1 else distinctCount
        val n0 = originRows.toDouble
        val d0 = adjusted.toDouble.min(n0)
        val expected = if (nextMaxRows < n0 && d0 > 1.0 && d0 < n0) {
          -d0 * math.expm1((n0 / d0) * math.log1p(-nextMaxRows / n0))
        } else {
          d0.min(nextMaxRows)
        }
        (findLeaf(plan).getOrElse(plan), expected)
      }
      ndvOpt.exists { case (origin, d) =>
        val ndvs = perOriginNdvs.computeIfAbsent(origin, _ => mutable.HashMap.empty)
        ndvs(attr.exprId) = ndvs.get(attr.exprId) match {
          case Some((prevD, prevCounted)) => (prevD.min(d), prevCounted && alreadyCounted)
          case None => (d, alreadyCounted)
        }
        val prevMax = Option(perOriginMaxRows.get(origin)).getOrElse(rowCount)
        perOriginMaxRows.put(origin, prevMax.min(nextMaxRows))
        true
      }
    }
  }

  private def constrainsAttr(cond: Expression, attr: Attribute): Boolean = cond match {
    case And(l, r) => constrainsAttr(l, attr) || constrainsAttr(r, attr)
    case _: IsNotNull | _: BloomFilterMightContain | _: DynamicPruning => false
    case other => other.references.contains(attr)
  }

  private def findLeaf(p: LogicalPlan): Option[LeafNode] = p match {
    case lqs: LogicalQueryStage => findLeaf(lqs.logicalPlan)
    case leaf: LeafNode => Some(leaf)
    case Filter(_, child) => findLeaf(child)
    case Project(_, child) => findLeaf(child)
    case _ => None
  }

  private def isCartesianFallback(join: Join): Boolean = join match {
    case ExtractAllEquiJoinKeys(
        Inner | LeftOuter | RightOuter | FullOuter,
        leftKeys, rightKeys, _, _, left, right, _) =>
      val hasKeyStats = leftKeys.zip(rightKeys).exists { case (lk, rk) =>
        (CharVarcharUtils.stripCastToPlainString(lk),
          CharVarcharUtils.stripCastToPlainString(rk)) match {
          case (la: Attribute, ra: Attribute) =>
            left.stats.attributeStats.get(la).exists(_.hasCountStats) &&
              right.stats.attributeStats.get(ra).exists(_.hasCountStats)
          case _ => false
        }
      }
      val leftUnique = left.distinctKeys.exists(_.subsetOf(DistinctKeyVisitor.joinKeySet(leftKeys)))
      val rightUnique =
        right.distinctKeys.exists(_.subsetOf(DistinctKeyVisitor.joinKeySet(rightKeys)))
      !hasKeyStats && !leftUnique && !rightUnique && (for {
        lr <- left.stats.rowCount if lr > 1
        rr <- right.stats.rowCount if rr > 1
        jr <- join.stats.rowCount
      } yield jr == lr * rr).getOrElse(false)
    case _ => false
  }

  private def hasCartesianFallbackRowCount(p: LogicalPlan): Boolean = p match {
    case Join(left, _, LeftExistence(_) | LeftSingle, _, _) => hasCartesianFallbackRowCount(left)
    case j: Join =>
      isCartesianFallback(j) ||
        hasCartesianFallbackRowCount(j.left) ||
        hasCartesianFallbackRowCount(j.right)
    case u: Union => u.children.exists(hasCartesianFallbackRowCount)
    case i: Intersect =>
      val chosen = if (i.left.stats.sizeInBytes < i.right.stats.sizeInBytes) i.left else i.right
      hasCartesianFallbackRowCount(chosen)
    case _: Aggregate | _: Distinct | _: GlobalLimit | _: LocalLimit | _: Tail | _: Sample =>
      false
    case u: UnaryNode => hasCartesianFallbackRowCount(u.child)
    case _ => false
  }

  private def unwrapLogicalQueryStages(plan: LogicalPlan): LogicalPlan = {
    if (!plan.containsPattern(LOGICAL_QUERY_STAGE)) {
      plan
    } else {
      plan.transformDownWithPruning(_.containsPattern(LOGICAL_QUERY_STAGE)) {
        case lqs: LogicalQueryStage => lqs.logicalPlan
      }
    }
  }
}
