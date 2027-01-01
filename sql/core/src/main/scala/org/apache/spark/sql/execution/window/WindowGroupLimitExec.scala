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

package org.apache.spark.sql.execution.window

import org.apache.spark.network.util.JavaUtils
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Ascending, Attribute, AttributeSet, BindReferences, BoundReference, Expression, SortOrder, SortPrefix, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, CodeGenerator, ExprCode, GenerateOrdering, GenerateUnsafeProjection}
import org.apache.spark.sql.catalyst.plans.physical.{AllTuples, ClusteredDistribution, Distribution, Partitioning}
import org.apache.spark.sql.catalyst.util.UnsafeRowUtils
import org.apache.spark.sql.execution.{BlockingOperatorWithCodegen, CodegenSupport, SortPrefixUtils, SparkPlan, UnaryExecNode}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.types.{StructField, StructType}

sealed trait WindowGroupLimitMode {
  def isPartial: Boolean = this match {
    case Partial | PartialHash => true
    case Final | FinalHash => false
  }

  def isHash: Boolean = this match {
    case PartialHash | FinalHash => true
    case Partial | Final => false
  }
}

case object Partial extends WindowGroupLimitMode

case object PartialHash extends WindowGroupLimitMode

case object Final extends WindowGroupLimitMode

case object FinalHash extends WindowGroupLimitMode

/**
 * This operator is designed to filter out unnecessary rows before WindowExec
 * for top-k computation. When `rankLikeFunction` is `RowNumber`, it emits exactly the first
 * `limit` rows of each group of byte-equal partition keys; `InferWindowGroupLimit`'s top-1
 * elimination relies on that exact-output guarantee to drop the `Window`/`Filter` that would
 * otherwise re-check these rows (see its class doc for the binary-stable partition key
 * requirement that guarantee depends on).
 * @param partitionSpec Should be the same as [[WindowExec#partitionSpec]].
 * @param orderSpec Should be the same as [[WindowExec#orderSpec]].
 * @param rankLikeFunction The function to compute row rank, should be RowNumber/Rank/DenseRank.
 * @param limit The limit for rank value.
 * @param mode The mode describes [[WindowGroupLimitExec]] before or after shuffle.
 * @param child The child spark plan.
 */
case class WindowGroupLimitExec(
    partitionSpec: Seq[Expression],
    orderSpec: Seq[SortOrder],
    rankLikeFunction: Expression,
    limit: Int,
    mode: WindowGroupLimitMode,
    child: SparkPlan) extends UnaryExecNode with BlockingOperatorWithCodegen {

  override def output: Seq[Attribute] = child.output

  override def requiredChildDistribution: Seq[Distribution] = mode match {
    case Partial | PartialHash => super.requiredChildDistribution
    case Final | FinalHash =>
      if (partitionSpec.isEmpty) {
        AllTuples :: Nil
      } else {
        ClusteredDistribution(partitionSpec) :: Nil
      }
  }

  override def requiredChildOrdering: Seq[Seq[SortOrder]] = mode match {
    case PartialHash | FinalHash => Seq(Nil)
    case Partial | Final => Seq(partitionSpec.map(SortOrder(_, Ascending)) ++ orderSpec)
  }

  override def outputOrdering: Seq[SortOrder] = mode match {
    case PartialHash | FinalHash => Nil
    case Partial | Final => child.outputOrdering
  }

  override def outputPartitioning: Partitioning = child.outputPartitioning

  override lazy val metrics = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows")) ++
    (mode match {
      case PartialHash =>
        Map(
          "peakMemory" -> SQLMetrics.createSizeMetric(sparkContext, "peak memory"),
          "spillSize" -> SQLMetrics.createSizeMetric(sparkContext, "spill size"),
          "numTasksFallBacked" ->
            SQLMetrics.createMetric(sparkContext, "number of sort fallback tasks"),
          "numPassthroughRows" ->
            SQLMetrics.createMetric(sparkContext, "number of pass-through rows"))
      case FinalHash =>
        Map(
          "peakMemory" -> SQLMetrics.createSizeMetric(sparkContext, "peak memory"),
          "spillSize" -> SQLMetrics.createSizeMetric(sparkContext, "spill size"),
          "numTasksFallBacked" ->
            SQLMetrics.createMetric(sparkContext, "number of sort fallback tasks"))
      case _ => Map.empty
    })

  // Test-only memory cap (not a SQLConf) to trigger compaction or sort fallback cleanly in tests.
  private val testMaxBytes: Long = {
    Option(session).flatMap { s =>
      Option(s.conf.get(WindowGroupLimitExec.HASH_TEST_MAX_BYTES_KEY, null))
    }.filter(_.nonEmpty).map(JavaUtils.byteStringAsBytes).getOrElse(Long.MaxValue)
  }

  private def isAdaptivePartial: Boolean =
    mode == PartialHash && conf.windowGroupLimitHashAdaptivePartialEnabled

  override def supportCodegen: Boolean = mode.isHash

  override def inputRDDs(): Seq[RDD[InternalRow]] = {
    child.asInstanceOf[CodegenSupport].inputRDDs()
  }

  // Evaluate only partition keys and the leading order key before probing; payload columns are
  // lazily evaluated and materialized into an UnsafeRow only when a row is not rejected by prefix.
  override def usedInputs: AttributeSet = if (mode.isHash) {
    AttributeSet(partitionSpec.flatMap(_.references) ++ orderSpec.head.references)
  } else {
    super.usedInputs
  }

  override def needStopCheck: Boolean = isAdaptivePartial

  override def needCopyResult: Boolean = isAdaptivePartial && (child match {
    case c: CodegenSupport => c.needCopyResult
    case _ => false
  })

  private var driverTerm: String = _
  private var emitRowFuncName: String = _

  private def createCodegenHelper(): HashTop1CodegenHelper = {
    new HashTop1CodegenHelper(
      partitionSpec,
      orderSpec,
      child.output,
      mode == PartialHash,
      conf.windowGroupLimitHashAdaptivePartialEnabled,
      conf.adaptivePartialAggregationMinRows,
      testMaxBytes)
  }

  override protected def doProduce(ctx: CodegenContext): String = {
    val helperObj = ctx.addReferenceObj("top1Helper", createCodegenHelper())
    val peakMemory = metricTerm(ctx, "peakMemory")
    val spillSize = metricTerm(ctx, "spillSize")
    val numTasksFallBacked = metricTerm(ctx, "numTasksFallBacked")
    val numOutputRows = metricTerm(ctx, "numOutputRows")

    driverTerm = ctx.addMutableState(
      classOf[HashTop1Driver].getName,
      "top1Driver",
      v => s"$v = $helperObj.createDriver($peakMemory, $spillSize, $numTasksFallBacked);",
      forceInline = true)
    val childrenConsumed = ctx.addMutableState(CodeGenerator.JAVA_BOOLEAN, "childrenConsumed")
    val finished = ctx.addMutableState(CodeGenerator.JAVA_BOOLEAN, "top1Finished")

    val rowArg = ctx.freshName("outRow")
    val emitName = ctx.freshName("emitTop1Row")
    emitRowFuncName = ctx.addNewFunction(emitName,
      s"""
         |private void $emitName(UnsafeRow $rowArg) throws java.io.IOException {
         |  $numOutputRows.add(1L);
         |  ${consume(ctx, null, rowArg)}
         |}
       """.stripMargin)

    val buildName = ctx.freshName("buildTop1")
    val buildFunc = ctx.addNewFunction(buildName,
      s"""
         |private void $buildName(int partitionIndex) throws java.io.IOException {
         |  ${child.asInstanceOf[CodegenSupport].produce(ctx, this)}
         |}
       """.stripMargin)

    val outRow1 = ctx.freshName("outRow")
    val outRow2 = ctx.freshName("outRow")
    s"""
       |while ($limitNotReachedCond $driverTerm.hasDrainNext()) {
       |  UnsafeRow $outRow1 = $driverTerm.nextDrainRow();
       |  $emitRowFuncName($outRow1);
       |  if (shouldStop()) return;
       |}
       |if (!$childrenConsumed) {
       |  $buildFunc(partitionIndex);
       |  if (shouldStop()) return;
       |  $childrenConsumed = true;
       |}
       |if (!$finished) {
       |  $driverTerm.finishBuild();
       |  $finished = true;
       |  while ($limitNotReachedCond $driverTerm.hasDrainNext()) {
       |    UnsafeRow $outRow2 = $driverTerm.nextDrainRow();
       |    $emitRowFuncName($outRow2);
       |    if (shouldStop()) return;
       |  }
       |}
     """.stripMargin
  }

  override def doConsume(ctx: CodegenContext, input: Seq[ExprCode], row: ExprCode): String = {
    val keySchema = StructType(partitionSpec.zipWithIndex.map { case (e, i) =>
      StructField(s"k$i", e.dataType, e.nullable)
    })
    val binaryStableKey = UnsafeRowUtils.isBinaryStable(keySchema)
    ctx.INPUT_ROW = null
    ctx.currentVars = input
    val keyCode = GenerateUnsafeProjection.createCode(
      ctx, BindReferences.bindReferences(partitionSpec, child.output))
    val keyHashExpr = if (binaryStableKey) s"${keyCode.value}.hashCode()" else "0"

    val firstOrder = BindReferences.bindReference(orderSpec.head, child.output)
    val hasPrefix = SortPrefixUtils.getPrefixComparator(firstOrder).compare(0L, 1L) != 0
    val prefixVar = ctx.freshName("orderPrefix")
    val prefixAssign = if (hasPrefix) {
      val prefixExpr = SortPrefix(firstOrder)
      ctx.INPUT_ROW = null
      ctx.currentVars = input
      val ev = prefixExpr.genCode(ctx)
      s"""
         |${ev.code}
         |$prefixVar = ${ev.isNull} ? ${prefixExpr.nullValue}L : ${ev.value};
       """.stripMargin
    } else {
      ""
    }

    val (materializeRowCode, rowVal) = if (row.code.isEmpty) {
      ("", s"(UnsafeRow)${row.value}")
    } else {
      val evalPayload = evaluateVariables(input)
      ctx.INPUT_ROW = null
      ctx.currentVars = input
      val rowEv = GenerateUnsafeProjection.createCode(
        ctx,
        child.output.zipWithIndex.map { case (a, i) =>
          BoundReference(i, a.dataType, a.nullable)
        },
        useSubexprElimination = false)
      (s"$evalPayload\n${rowEv.code}", rowEv.value)
    }

    val keyVar = ctx.freshName("top1Key")
    val action = ctx.freshName("top1Action")
    val probeBlock =
      s"""
         |${keyCode.code}
         |$keyVar = ${keyCode.value};
         |$prefixAssign
         |$action = $driverTerm.probe($keyVar, $keyHashExpr, $prefixVar);
       """.stripMargin
    val dispatchProbe = if (isAdaptivePartial) {
      s"""
         |if ($driverTerm.isBypassed()) {
         |  $action = ${HashTop1Driver.ACTION_PASSTHROUGH};
         |} else {
         |  $probeBlock
         |}
       """.stripMargin
    } else {
      probeBlock
    }

    val emitPassthrough = if (mode == PartialHash) {
      val numPassthroughRows = metricTerm(ctx, "numPassthroughRows")
      s"""
         |$numPassthroughRows.add(1L);
         |$emitRowFuncName($rowVal);
       """.stripMargin
    } else {
      ""
    }

    s"""
       |UnsafeRow $keyVar = null;
       |long $prefixVar = 0L;
       |int $action;
       |$dispatchProbe
       |if ($action != ${HashTop1Driver.ACTION_DONE}) {
       |  $materializeRowCode
       |  if ($action == ${HashTop1Driver.ACTION_ACCEPT} ||
       |      $action == ${HashTop1Driver.ACTION_FULL_CMP}) {
       |    if ($driverTerm.acceptRow($keyVar, $rowVal, $prefixVar,
       |        $action == ${HashTop1Driver.ACTION_FULL_CMP})) {
       |      $emitPassthrough
       |    }
       |  } else if ($action == ${HashTop1Driver.ACTION_SORTER}) {
       |    $driverTerm.insertToSorter($rowVal);
       |  } else {
       |    $emitPassthrough
       |  }
       |}
     """.stripMargin
  }

  protected override def doExecute(): RDD[InternalRow] = {
    val evaluatorFactory = mode match {
      case PartialHash | FinalHash =>
        val isPartial = mode == PartialHash
        new HashWindowGroupLimitEvaluatorFactory(
          createCodegenHelper(),
          longMetric("numOutputRows"),
          longMetric("peakMemory"),
          longMetric("spillSize"),
          longMetric("numTasksFallBacked"),
          if (isPartial) longMetric("numPassthroughRows") else null)
      case Partial | Final =>
        new WindowGroupLimitEvaluatorFactory(
          partitionSpec,
          orderSpec,
          rankLikeFunction,
          limit,
          child.output,
          longMetric("numOutputRows"))
    }

    if (conf.usePartitionEvaluator) {
      child.execute().mapPartitionsWithEvaluator(evaluatorFactory)
    } else {
      child.execute().mapPartitionsWithIndexInternal { (index, rowIterator) =>
        val evaluator = evaluatorFactory.createEvaluator()
        evaluator.eval(index, rowIterator)
      }
    }
  }

  override protected def withNewChildInternal(newChild: SparkPlan): WindowGroupLimitExec =
    copy(child = newChild)
}

object WindowGroupLimitExec {
  private[window] val HASH_TEST_MAX_BYTES_KEY = "spark.sql.windowGroupLimitHash.testMaxBytes"
}

abstract class BaseLimitIterator extends Iterator[InternalRow] {
  def numOutputRows: SQLMetric

  def input: Iterator[InternalRow]

  def limit: Int

  var rank = 0

  var nextRow: UnsafeRow = null

  // Increase the rank value.
  def increaseRank(): Unit

  override def hasNext: Boolean = rank < limit && input.hasNext

  override def next(): InternalRow = {
    if (!hasNext) throw new NoSuchElementException
    nextRow = input.next().asInstanceOf[UnsafeRow]
    increaseRank()
    numOutputRows += 1
    nextRow
  }

  def reset(): Unit
}

case class SimpleLimitIterator(
    input: Iterator[InternalRow],
    limit: Int,
    numOutputRows: SQLMetric) extends BaseLimitIterator {

  override def increaseRank(): Unit = {
    rank += 1
  }

  override def reset(): Unit = {
    rank = 0
  }
}

trait OrderSpecProvider {
  def output: Seq[Attribute]
  def orderSpec: Seq[SortOrder]

  val ordering = GenerateOrdering.generate(orderSpec, output)
  var currentRankRow: UnsafeRow = null
}

case class RankLimitIterator(
    output: Seq[Attribute],
    input: Iterator[InternalRow],
    orderSpec: Seq[SortOrder],
    limit: Int,
    numOutputRows: SQLMetric) extends BaseLimitIterator with OrderSpecProvider {

  var count = 0

  override def increaseRank(): Unit = {
    if (count == 0) {
      currentRankRow = nextRow.copy()
    } else {
      if (ordering.compare(currentRankRow, nextRow) != 0) {
        rank = count
        currentRankRow = nextRow.copy()
      }
    }
    count += 1
  }

  override def reset(): Unit = {
    rank = 0
    count = 0
    currentRankRow = null
  }
}

case class DenseRankLimitIterator(
    output: Seq[Attribute],
    input: Iterator[InternalRow],
    orderSpec: Seq[SortOrder],
    limit: Int,
    numOutputRows: SQLMetric) extends BaseLimitIterator with OrderSpecProvider {

  override def increaseRank(): Unit = {
    if (currentRankRow == null) {
      currentRankRow = nextRow.copy()
    } else {
      if (ordering.compare(currentRankRow, nextRow) != 0) {
        rank += 1
        currentRankRow = nextRow.copy()
      }
    }
  }

  override def reset(): Unit = {
    rank = 0
    currentRankRow = null
  }
}

class GroupedLimitIterator(
    input: Iterator[InternalRow],
    output: Seq[Attribute],
    partitionSpec: Seq[Expression],
    createLimitIterator: Iterator[InternalRow] => BaseLimitIterator)
  extends Iterator[InternalRow] {

  val grouping = UnsafeProjection.create(partitionSpec, output)

  // Manage the stream and the grouping.
  var nextRow: UnsafeRow = null
  var nextGroup: UnsafeRow = null
  var nextRowAvailable: Boolean = false
  protected[this] def fetchNextRow(): Unit = {
    nextRowAvailable = input.hasNext
    if (nextRowAvailable) {
      nextRow = input.next().asInstanceOf[UnsafeRow]
      nextGroup = grouping(nextRow)
    }
  }
  fetchNextRow()

  var groupIterator: GroupIterator = _
  var limitIterator: BaseLimitIterator = _
  if (nextRowAvailable) {
    groupIterator = new GroupIterator()
    limitIterator = createLimitIterator(groupIterator)
  }

  override final def hasNext: Boolean = nextRowAvailable && {
    if (!limitIterator.hasNext) {
      // if `limitIterator.hasNext` is false, we should jump to the next group if present
      groupIterator.skipRemainingRows()
      limitIterator.reset()
    }
    limitIterator.hasNext
  }

  override final def next(): InternalRow = {
    if (!hasNext) throw new NoSuchElementException
    limitIterator.next()
  }

  class GroupIterator() extends Iterator[InternalRow] {
    // Before we start to fetch new input rows, make a copy of nextGroup.
    var currentGroup = nextGroup.copy()

    def hasNext: Boolean = nextRowAvailable && nextGroup == currentGroup

    def next(): InternalRow = {
      if (!hasNext) throw new NoSuchElementException
      val currentRow = nextRow.copy()
      fetchNextRow()
      currentRow
    }

    def skipRemainingRows(): Unit = {
      // Skip all the remaining rows in this group
      while (hasNext) {
        fetchNextRow()
      }

      // Switch to next group
      if (nextRowAvailable) currentGroup = nextGroup.copy()
    }
  }
}
