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

package org.apache.spark.sql.execution.joins

import org.apache.spark.{PartitionEvaluator, PartitionEvaluatorFactory}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, GenericInternalRow, JoinedRow, Predicate, Projection, RowOrdering, UnsafeProjection}
import org.apache.spark.sql.catalyst.plans.{ExistenceJoin, FullOuter, InnerLike, JoinType, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.execution.{RowIterator, SparkPlan}
import org.apache.spark.sql.execution.metric.SQLMetric

class SortMergeJoinEvaluatorFactory(
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    joinType: JoinType,
    condition: Option[Expression],
    left: SparkPlan,
    right: SparkPlan,
    output: Seq[Attribute],
    inMemoryThreshold: Int,
    spillThreshold: Int,
    sizeInBytesSpillThreshold: Long,
    numOutputRows: SQLMetric,
    spillSize: SQLMetric,
    onlyBufferFirstMatchedRow: Boolean,
    streamedOnlyCondition: Option[Expression] = None,
    restCondition: Option[Expression] = None,
    rangeProbeSessionFactory: Option[RangeGroupProbe.SessionFactory] = None)
    extends PartitionEvaluatorFactory[InternalRow, InternalRow] {
  override def createEvaluator(): PartitionEvaluator[InternalRow, InternalRow] =
    new SortMergeJoinEvaluator

  private class SortMergeJoinEvaluator extends PartitionEvaluator[InternalRow, InternalRow] {

    private def cleanupResources(): Unit = {
      IndexedSeq(left, right).foreach(_.cleanupResources())
    }
    private def createLeftKeyGenerator(): Projection =
      UnsafeProjection.create(leftKeys, left.output)

    private def createRightKeyGenerator(): Projection =
      UnsafeProjection.create(rightKeys, right.output)

    override def eval(
        partitionIndex: Int,
        inputs: Iterator[InternalRow]*): Iterator[InternalRow] = {
      assert(inputs.length == 2)
      val leftIter = inputs(0)
      val rightIter = inputs(1)

      val boundCondition: InternalRow => Boolean = {
        condition.map { cond =>
          Predicate.create(cond, left.output ++ right.output).eval _
        }.getOrElse {
          (r: InternalRow) => true
        }
      }

      // An ordering that can be used to compare keys from both sides.
      val keyOrdering = RowOrdering.createNaturalAscendingOrdering(leftKeys.map(_.dataType))
      val resultProj: InternalRow => InternalRow = UnsafeProjection.create(output, output)

      val probeSession = rangeProbeSessionFactory.map(_.createSession()).orNull

      def createScanner(
          streamedKeyGen: Projection,
          bufferedKeyGen: Projection,
          streamedIter: RowIterator,
          bufferedIter: RowIterator,
          onlyBufferFirstMatch: Boolean = false): SortMergeJoinScanner = {
        new SortMergeJoinScanner(
          streamedKeyGen,
          bufferedKeyGen,
          keyOrdering,
          streamedIter,
          bufferedIter,
          inMemoryThreshold,
          spillThreshold,
          sizeInBytesSpillThreshold,
          spillSize,
          cleanupResources,
          onlyBufferFirstMatch,
          probeSession)
      }

      /**
       * Scans `smjScanner.candidatesFor(streamedRow)` until `matchCondition` is satisfied or the
       * candidates are exhausted, signaling early completion via `finishProbe` either way -
       * shared by LeftSemi, LeftAnti, and ExistenceJoin, which differ only in what they do with
       * the result.
       */
      def probeForMatch(
          smjScanner: SortMergeJoinScanner,
          streamedRow: InternalRow,
          joinRow: JoinedRow,
          matchCondition: InternalRow => Boolean): Boolean = {
        var found = false
        val rightMatchesIterator = smjScanner.candidatesFor(streamedRow)
        while (!found && rightMatchesIterator.hasNext) {
          joinRow(streamedRow, rightMatchesIterator.next())
          found = matchCondition(joinRow)
        }
        // A match stops reading before rightMatchesIterator drains; a no-match already drained
        // it to hasNext() == false, so this is a harmless no-op in that case.
        smjScanner.finishProbe()
        found
      }

      joinType match {
        case _: InnerLike =>
          new RowIterator {
            private[this] var currentLeftRow: InternalRow = _
            private[this] var rightMatchesIterator: Iterator[InternalRow] = null
            private[this] val smjScanner = createScanner(
              createLeftKeyGenerator(),
              createRightKeyGenerator(),
              RowIterator.fromScala(leftIter),
              RowIterator.fromScala(rightIter))
            private[this] val joinRow = new JoinedRow

            if (smjScanner.findNextInnerJoinRows()) {
              currentLeftRow = smjScanner.getStreamedRow
              rightMatchesIterator = smjScanner.candidatesFor(smjScanner.getStreamedRow)
            }

            override def advanceNext(): Boolean = {
              while (rightMatchesIterator != null) {
                // A while, not an if: an equi-key match guarantees a non-empty buffer, but
                // a range-indexed group's candidates can still come back empty for a
                // streamed row whose range key overlaps nothing in it, so the freshly
                // reassigned iterator below may itself need skipping again.
                while (!rightMatchesIterator.hasNext) {
                  // The current streamed row's candidates are exhausted; mark its probe
                  // finished before moving on, whether that means a new row's candidates or
                  // the end of the stream.
                  smjScanner.finishProbe()
                  if (smjScanner.findNextInnerJoinRows()) {
                    currentLeftRow = smjScanner.getStreamedRow
                    rightMatchesIterator = smjScanner.candidatesFor(currentLeftRow)
                  } else {
                    currentLeftRow = null
                    rightMatchesIterator = null
                    return false
                  }
                }
                joinRow(currentLeftRow, rightMatchesIterator.next())
                if (boundCondition(joinRow)) {
                  numOutputRows += 1
                  return true
                }
              }
              false
            }

            override def getRow: InternalRow = resultProj(joinRow)
          }.toScala

        case LeftOuter =>
          val smjScanner = createScanner(
            createLeftKeyGenerator(),
            createRightKeyGenerator(),
            RowIterator.fromScala(leftIter),
            RowIterator.fromScala(rightIter))
          val rightNullRow = new GenericInternalRow(right.output.length)
          val boundStreamedOnly: InternalRow => Boolean = streamedOnlyCondition.map {
            Predicate.create(_, left.output).eval _
          }.getOrElse((_: InternalRow) => true)
          val boundRest: InternalRow => Boolean = restCondition.map {
            Predicate.create(_, left.output ++ right.output).eval _
          }.getOrElse((_: InternalRow) => true)
          new LeftOuterIterator(
            smjScanner,
            rightNullRow,
            boundStreamedOnly,
            boundRest,
            resultProj,
            numOutputRows).toScala

        case RightOuter =>
          val smjScanner = createScanner(
            createRightKeyGenerator(),
            createLeftKeyGenerator(),
            RowIterator.fromScala(rightIter),
            RowIterator.fromScala(leftIter))
          val leftNullRow = new GenericInternalRow(left.output.length)
          val boundStreamedOnly: InternalRow => Boolean = streamedOnlyCondition.map {
            Predicate.create(_, right.output).eval _
          }.getOrElse((_: InternalRow) => true)
          val boundRest: InternalRow => Boolean = restCondition.map {
            Predicate.create(_, left.output ++ right.output).eval _
          }.getOrElse((_: InternalRow) => true)
          new RightOuterIterator(
            smjScanner,
            leftNullRow,
            boundStreamedOnly,
            boundRest,
            resultProj,
            numOutputRows).toScala

        case FullOuter =>
          val leftNullRow = new GenericInternalRow(left.output.length)
          val rightNullRow = new GenericInternalRow(right.output.length)
          val smjScanner = new SortMergeFullOuterJoinScanner(
            leftKeyGenerator = createLeftKeyGenerator(),
            rightKeyGenerator = createRightKeyGenerator(),
            keyOrdering,
            leftIter = RowIterator.fromScala(leftIter),
            rightIter = RowIterator.fromScala(rightIter),
            boundCondition,
            leftNullRow,
            rightNullRow)

          new FullOuterIterator(smjScanner, resultProj, numOutputRows).toScala

        case LeftSemi =>
          new RowIterator {
            private[this] var currentLeftRow: InternalRow = _
            private[this] val smjScanner = createScanner(
              createLeftKeyGenerator(),
              createRightKeyGenerator(),
              RowIterator.fromScala(leftIter),
              RowIterator.fromScala(rightIter),
              onlyBufferFirstMatchedRow)
            private[this] val joinRow = new JoinedRow

            override def advanceNext(): Boolean = {
              while (smjScanner.findNextInnerJoinRows()) {
                val currentRightMatches = smjScanner.getBufferedMatches
                currentLeftRow = smjScanner.getStreamedRow
                if (currentRightMatches != null && currentRightMatches.length > 0) {
                  if (probeForMatch(smjScanner, currentLeftRow, joinRow, boundCondition)) {
                    numOutputRows += 1
                    return true
                  }
                }
              }
              false
            }

            override def getRow: InternalRow = currentLeftRow
          }.toScala

        case LeftAnti =>
          val boundStreamedOnly: InternalRow => Boolean = streamedOnlyCondition.map {
            Predicate.create(_, left.output).eval _
          }.getOrElse((_: InternalRow) => true)
          val boundRest: InternalRow => Boolean = restCondition.map {
            Predicate.create(_, left.output ++ right.output).eval _
          }.getOrElse((_: InternalRow) => true)
          new RowIterator {
            private[this] var currentLeftRow: InternalRow = _
            private[this] val smjScanner = createScanner(
              createLeftKeyGenerator(),
              createRightKeyGenerator(),
              RowIterator.fromScala(leftIter),
              RowIterator.fromScala(rightIter),
              onlyBufferFirstMatchedRow)
            private[this] val joinRow = new JoinedRow

            override def advanceNext(): Boolean = {
              while (smjScanner.findNextOuterJoinRows()) {
                currentLeftRow = smjScanner.getStreamedRow
                if (!boundStreamedOnly(currentLeftRow)) {
                  // streamed-only predicate is false/null -> full condition is false -> emit row
                  numOutputRows += 1
                  return true
                }
                val currentRightMatches = smjScanner.getBufferedMatches
                if (currentRightMatches == null || currentRightMatches.length == 0) {
                  numOutputRows += 1
                  return true
                }
                val found = probeForMatch(smjScanner, currentLeftRow, joinRow, boundRest)
                if (!found) {
                  numOutputRows += 1
                  return true
                }
              }
              false
            }

            override def getRow: InternalRow = currentLeftRow
          }.toScala

        case j: ExistenceJoin =>
          val boundStreamedOnly: InternalRow => Boolean = streamedOnlyCondition.map {
            Predicate.create(_, left.output).eval _
          }.getOrElse((_: InternalRow) => true)
          val boundRest: InternalRow => Boolean = restCondition.map {
            Predicate.create(_, left.output ++ right.output).eval _
          }.getOrElse((_: InternalRow) => true)
          new RowIterator {
            private[this] var currentLeftRow: InternalRow = _
            private[this] val result: InternalRow = new GenericInternalRow(Array[Any](null))
            private[this] val smjScanner = createScanner(
              createLeftKeyGenerator(),
              createRightKeyGenerator(),
              RowIterator.fromScala(leftIter),
              RowIterator.fromScala(rightIter),
              onlyBufferFirstMatchedRow)
            private[this] val joinRow = new JoinedRow

            override def advanceNext(): Boolean = {
              while (smjScanner.findNextOuterJoinRows()) {
                currentLeftRow = smjScanner.getStreamedRow
                if (!boundStreamedOnly(currentLeftRow)) {
                  // streamed-only predicate is false/null -> full condition is false ->
                  // exists=false
                  result.setBoolean(0, false)
                  numOutputRows += 1
                  return true
                }
                val currentRightMatches = smjScanner.getBufferedMatches
                val found = if (currentRightMatches != null && currentRightMatches.length > 0) {
                  probeForMatch(smjScanner, currentLeftRow, joinRow, boundRest)
                } else {
                  false
                }
                result.setBoolean(0, found)
                numOutputRows += 1
                return true
              }
              false
            }

            override def getRow: InternalRow = resultProj(joinRow(currentLeftRow, result))
          }.toScala

        case x =>
          throw new IllegalArgumentException(s"SortMergeJoin should not take $x as the JoinType")
      }

    }
  }
}
