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
import org.apache.spark.sql.catalyst.expressions.{Ascending, Attribute, AttributeSet, BindReferences, BoundReference, Expression, SortOrder, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, CodeGenerator, ExprCode, GenerateOrdering, GenerateUnsafeProjection}
import org.apache.spark.sql.catalyst.plans.physical.{AllTuples, ClusteredDistribution, Distribution, Partitioning}
import org.apache.spark.sql.execution.{BlockingOperatorWithCodegen, CodegenSupport, SparkPlan, UnaryExecNode}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}

sealed trait WindowGroupLimitMode {
  def isPartial: Boolean = this match {
    case Partial | PartialHash | PartialGrouped => true
    case Final | FinalHash | FinalGrouped => false
  }

  def isHash: Boolean = this match {
    case PartialHash | FinalHash => true
    case _ => false
  }

  def isGrouped: Boolean = this match {
    case PartialGrouped | FinalGrouped => true
    case _ => false
  }
}

case object Partial extends WindowGroupLimitMode

case object PartialHash extends WindowGroupLimitMode

case object PartialGrouped extends WindowGroupLimitMode

case object Final extends WindowGroupLimitMode

case object FinalHash extends WindowGroupLimitMode

case object FinalGrouped extends WindowGroupLimitMode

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
    case Partial | PartialHash | PartialGrouped => super.requiredChildDistribution
    case Final | FinalHash | FinalGrouped =>
      if (partitionSpec.isEmpty) {
        AllTuples :: Nil
      } else {
        ClusteredDistribution(partitionSpec) :: Nil
      }
  }

  override def requiredChildOrdering: Seq[Seq[SortOrder]] = mode match {
    case PartialHash | FinalHash => Seq(Nil)
    case PartialGrouped | FinalGrouped =>
      Seq(WindowGroupLimitExec.groupedPrefixOrdering(partitionSpec, child.outputOrdering)
        .getOrElse(partitionSpec.map(SortOrder(_, Ascending))))
    case Partial | Final => Seq(partitionSpec.map(SortOrder(_, Ascending)) ++ orderSpec)
  }

  override def outputOrdering: Seq[SortOrder] = mode match {
    case PartialHash | FinalHash => Nil
    case PartialGrouped | FinalGrouped =>
      WindowGroupLimitExec.groupedPrefixOrdering(partitionSpec, child.outputOrdering)
        .getOrElse(Nil)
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
          "numTasksSpilled" -> SQLMetrics.createMetric(sparkContext, "number of spilled tasks"),
          "numPassthroughRows" ->
            SQLMetrics.createMetric(sparkContext, "number of pass-through rows"))
      case FinalHash =>
        Map(
          "peakMemory" -> SQLMetrics.createSizeMetric(sparkContext, "peak memory"),
          "spillSize" -> SQLMetrics.createSizeMetric(sparkContext, "spill size"),
          "numTasksSpilled" -> SQLMetrics.createMetric(sparkContext, "number of spilled tasks"))
      case _ => Map.empty
    })

  // Test-only memory cap (not a SQLConf) to trigger compaction or spill cleanly in tests.
  private val testMaxBytes: Long = {
    Option(session).flatMap { s =>
      Option(s.conf.get(WindowGroupLimitExec.HASH_TEST_MAX_BYTES_KEY, null))
    }.filter(_.nonEmpty).map(JavaUtils.byteStringAsBytes).getOrElse(Long.MaxValue)
  }

  override def supportCodegen: Boolean = mode.isHash || mode.isGrouped

  override def inputRDDs(): Seq[RDD[InternalRow]] = {
    child.asInstanceOf[CodegenSupport].inputRDDs()
  }

  // Evaluate only partition keys and the leading order key before probing; payload columns are
  // lazily evaluated and materialized into an UnsafeRow only when a row is not rejected by prefix.
  override def usedInputs: AttributeSet = if (mode.isHash || mode.isGrouped) {
    AttributeSet(partitionSpec.flatMap(_.references) ++ orderSpec.head.references)
  } else {
    super.usedInputs
  }

  override def needStopCheck: Boolean = mode == PartialHash || mode.isGrouped

  override def limitNotReachedChecks: Seq[String] =
    if (mode.isGrouped) parent.limitNotReachedChecks else Nil

  override def needCopyResult: Boolean = {
    if (mode.isGrouped && limit > 1) {
      true
    } else if (mode == PartialHash || mode.isGrouped) {
      child match {
        case c: CodegenSupport => c.needCopyResult
        case _ => false
      }
    } else {
      false
    }
  }

  private var driverTerm: String = _
  private var emitRowFuncName: String = _

  private def createHashConfig(): HashTopNConfig = {
    HashTopNConfig(
      new KeyPayloadLayout(partitionSpec, orderSpec, child.output),
      limit,
      mode == PartialHash,
      conf.adaptivePartialAggregationMinRows,
      testMaxBytes)
  }

  private def createGroupedConfig(): GroupedTopNConfig = {
    val prefixOrd = WindowGroupLimitExec.groupedPrefixOrdering(partitionSpec, child.outputOrdering)
      .getOrElse(partitionSpec.map(SortOrder(_, Ascending)))
    val keyOrder = prefixOrd.flatMap { so =>
      val idx = partitionSpec.indexWhere(k => so.children.exists(k.semanticEquals))
      if (idx >= 0) {
        val expr = partitionSpec(idx)
        Some(SortOrder(
          BoundReference(idx, expr.dataType, expr.nullable),
          so.direction,
          so.nullOrdering,
          Seq.empty))
      } else {
        None
      }
    }
    GroupedTopNConfig(partitionSpec, orderSpec, child.output, limit, keyOrder)
  }

  private def addEmitAndProduceFuncs(
      ctx: CodegenContext,
      emitPrefix: String,
      consumePrefix: String): String = {
    val numOutputRows = metricTerm(ctx, "numOutputRows")
    val rowArg = ctx.freshName("outRow")
    val emitName = ctx.freshName(emitPrefix)
    emitRowFuncName = ctx.addNewFunction(emitName,
      s"""
         |private void $emitName(UnsafeRow $rowArg) throws java.io.IOException {
         |  $numOutputRows.add(1L);
         |  ${consume(ctx, null, rowArg)}
         |}
       """.stripMargin)

    val consumeName = ctx.freshName(consumePrefix)
    ctx.addNewFunction(consumeName,
      s"""
         |private void $consumeName(int partitionIndex) throws java.io.IOException {
         |  ${child.asInstanceOf[CodegenSupport].produce(ctx, this)}
         |}
       """.stripMargin)
  }

  private def genOrderPrefixCode(
      ctx: CodegenContext,
      input: Seq[ExprCode],
      prefixVar: String,
      declareVar: Boolean): String = {
    val orderPrefix = new OrderPrefixSpec(orderSpec, child.output)
    val lhs = if (declareVar) s"long $prefixVar" else prefixVar
    if (orderPrefix.hasPrefix) {
      ctx.INPUT_ROW = null
      ctx.currentVars = input
      val ev = orderPrefix.expr.genCode(ctx)
      s"""
         |${ev.code}
         |$lhs = ${ev.isNull} ? ${orderPrefix.nullValue}L : ${ev.value};
       """.stripMargin
    } else if (declareVar) {
      s"long $prefixVar = 0L;"
    } else {
      ""
    }
  }

  private def genFullRowProjection(
      ctx: CodegenContext,
      input: Seq[ExprCode],
      row: ExprCode): (String, String) = {
    if (row.code.isEmpty) {
      ("", s"(UnsafeRow)${row.value}")
    } else {
      ctx.INPUT_ROW = null
      ctx.currentVars = input
      val fullEv = GenerateUnsafeProjection.createCode(
        ctx,
        child.output.zipWithIndex.map { case (a, i) =>
          BoundReference(i, a.dataType, a.nullable)
        },
        useSubexprElimination = false)
      (fullEv.code.toString, fullEv.value.toString)
    }
  }

  override protected def doProduce(ctx: CodegenContext): String = {
    if (mode.isGrouped) doProduceGrouped(ctx) else doProduceHash(ctx)
  }

  private def doProduceGrouped(ctx: CodegenContext): String = {
    val cfgObj = ctx.addReferenceObj("groupedTopNConfig", createGroupedConfig())
    driverTerm = ctx.addMutableState(
      classOf[GroupedTopNDriver].getName,
      "groupedTopNDriver",
      v => s"$v = $cfgObj.createDriver();",
      forceInline = true)
    val childrenConsumed = ctx.addMutableState(CodeGenerator.JAVA_BOOLEAN, "groupedConsumed")
    val lastEmitted = ctx.addMutableState(CodeGenerator.JAVA_BOOLEAN, "groupedLastEmitted")
    val streamFunc = addEmitAndProduceFuncs(ctx, "emitGroupedRow", "streamGroupedTopN")

    val lastCount = ctx.freshName("lastCount")
    val idx = ctx.freshName("i")
    s"""
       |if (!$childrenConsumed) {
       |  $streamFunc(partitionIndex);
       |  if (shouldStop()) return;
       |  $childrenConsumed = true;
       |}
       |if ($limitNotReachedCond !$lastEmitted) {
       |  $lastEmitted = true;
       |  int $lastCount = $driverTerm.finishLastGroup();
       |  for (int $idx = 0; $idx < $lastCount; $idx++) {
       |    $emitRowFuncName($driverTerm.pendingEmitRow($idx));
       |  }
       |}
     """.stripMargin
  }

  private def doProduceHash(ctx: CodegenContext): String = {
    val cfgObj = ctx.addReferenceObj("topNConfig", createHashConfig())
    val peakMemory = metricTerm(ctx, "peakMemory")
    val spillSize = metricTerm(ctx, "spillSize")
    val numTasksSpilled = metricTerm(ctx, "numTasksSpilled")

    driverTerm = ctx.addMutableState(
      classOf[HashTopNDriver].getName,
      "topNDriver",
      v => s"$v = $cfgObj.createDriver($peakMemory, $spillSize, $numTasksSpilled);",
      forceInline = true)
    val childrenConsumed = ctx.addMutableState(CodeGenerator.JAVA_BOOLEAN, "childrenConsumed")
    val finished = ctx.addMutableState(CodeGenerator.JAVA_BOOLEAN, "topNFinished")
    val buildFunc = addEmitAndProduceFuncs(ctx, "emitTopNRow", "buildTopN")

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
    if (mode.isGrouped) doConsumeGrouped(ctx, input, row) else doConsumeHash(ctx, input, row)
  }

  private def doConsumeGrouped(ctx: CodegenContext, input: Seq[ExprCode], row: ExprCode): String = {
    ctx.INPUT_ROW = null
    ctx.currentVars = input
    val keyCode = GenerateUnsafeProjection.createCode(
      ctx, BindReferences.bindReferences(partitionSpec, child.output))
    val prefixVar = ctx.freshName("orderPrefix")
    val prefixSetup = genOrderPrefixCode(ctx, input, prefixVar, declareVar = true)
    val evalRemaining = if (row.code.isEmpty) "" else evaluateVariables(input)
    val (fullRowCode, rowVal) = genFullRowProjection(ctx, input, row)

    val action = ctx.freshName("groupedAction")
    val emitCount = ctx.freshName("emitCount")
    val idx = ctx.freshName("i")
    s"""
       |${keyCode.code}
       |$prefixSetup
       |int $action = $driverTerm.probe(${keyCode.value}, $prefixVar);
       |if ($action != ${GroupedTopNDriver.GROUPED_REJECT}) {
       |  $evalRemaining
       |  $fullRowCode
       |  if ($action == ${GroupedTopNDriver.GROUPED_NEW_GROUP}) {
       |    int $emitCount = $driverTerm.startNewGroup(${keyCode.value}, $rowVal, $prefixVar);
       |    for (int $idx = 0; $idx < $emitCount; $idx++) {
       |      $emitRowFuncName($driverTerm.pendingEmitRow($idx));
       |    }
       |  } else {
       |    $driverTerm.updateGroup($rowVal, $prefixVar,
       |      $action == ${GroupedTopNDriver.GROUPED_FULL_CMP});
       |  }
       |}
     """.stripMargin
  }

  private def doConsumeHash(ctx: CodegenContext, input: Seq[ExprCode], row: ExprCode): String = {
    val isPartial = mode == PartialHash
    val layout = new KeyPayloadLayout(partitionSpec, orderSpec, child.output)
    ctx.INPUT_ROW = null
    ctx.currentVars = input
    val keyCode = GenerateUnsafeProjection.createCode(
      ctx, BindReferences.bindReferences(partitionSpec, child.output))
    val keyHashExpr = if (layout.binaryStableKey) s"${keyCode.value}.hashCode()" else "0"

    val prefixVar = ctx.freshName("orderPrefix")
    val prefixAssign = genOrderPrefixCode(ctx, input, prefixVar, declareVar = false)
    val evalRemaining = if (row.code.isEmpty) "" else evaluateVariables(input)

    ctx.INPUT_ROW = null
    ctx.currentVars = input
    val payloadEv = GenerateUnsafeProjection.createCode(
      ctx,
      BindReferences.bindReferences(layout.payloadAttrs, child.output),
      useSubexprElimination = false)

    val (passthroughRowCode, passthroughRowVal) = if (!isPartial) {
      ("", "")
    } else {
      genFullRowProjection(ctx, input, row)
    }

    val keyVar = ctx.freshName("topNKey")
    val keyHashVar = ctx.freshName("topNKeyHash")
    val action = ctx.freshName("topNAction")
    val dispatchProbe = if (isPartial) {
      val wasBypassed = ctx.freshName("wasBypassed")
      s"""
         |boolean $wasBypassed = $driverTerm.isBypassed();
         |if ($wasBypassed && !$driverTerm.needsBypassSample()) {
         |  $action = ${HashTopNDriver.ACTION_PASSTHROUGH};
         |} else {
         |  ${keyCode.code}
         |  $keyVar = ${keyCode.value};
         |  $keyHashVar = $keyHashExpr;
         |  if ($wasBypassed && $driverTerm.observeBypassed($keyVar, $keyHashVar)) {
         |    $action = ${HashTopNDriver.ACTION_PASSTHROUGH};
         |  } else {
         |    $prefixAssign
         |    $action = $driverTerm.probe($keyVar, $keyHashVar, $prefixVar);
         |  }
         |}
       """.stripMargin
    } else {
      s"""
         |${keyCode.code}
         |$keyVar = ${keyCode.value};
         |$keyHashVar = $keyHashExpr;
         |$prefixAssign
         |$action = $driverTerm.probe($keyVar, $keyHashVar, $prefixVar);
       """.stripMargin
    }

    val emitDirectPassthrough = if (isPartial) {
      val numPassthroughRows = metricTerm(ctx, "numPassthroughRows")
      s"""
         |$passthroughRowCode
         |$numPassthroughRows.add(1L);
         |$emitRowFuncName($passthroughRowVal);
       """.stripMargin
    } else {
      ""
    }

    s"""
       |UnsafeRow $keyVar = null;
       |int $keyHashVar = 0;
       |long $prefixVar = 0L;
       |int $action;
       |$dispatchProbe
       |if ($action != ${HashTopNDriver.ACTION_DONE}) {
       |  $evalRemaining
       |  if ($action == ${HashTopNDriver.ACTION_PASSTHROUGH}) {
       |    $emitDirectPassthrough
       |  } else {
       |    ${payloadEv.code}
       |    if ($action == ${HashTopNDriver.ACTION_SPILL}) {
       |      $driverTerm.writeToSpill($keyVar, $keyHashVar, ${payloadEv.value}, $prefixVar);
       |    } else {
       |      $driverTerm.acceptRow($keyVar, $keyHashVar, ${payloadEv.value}, $prefixVar,
       |        $action == ${HashTopNDriver.ACTION_FULL_CMP});
       |    }
       |  }
       |}
     """.stripMargin
  }

  protected override def doExecute(): RDD[InternalRow] = {
    val evaluatorFactory = mode match {
      case PartialHash | FinalHash =>
        new HashWindowGroupLimitEvaluatorFactory(
          createHashConfig(),
          longMetric("numOutputRows"),
          longMetric("peakMemory"),
          longMetric("spillSize"),
          longMetric("numTasksSpilled"),
          if (mode == PartialHash) longMetric("numPassthroughRows") else null)
      case PartialGrouped | FinalGrouped =>
        new GroupedWindowGroupLimitEvaluatorFactory(
          createGroupedConfig(),
          longMetric("numOutputRows"))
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

  /**
   * Returns the shortest prefix of `childOrdering` that guarantees rows with equal `partitionSpec`
   * keys arrive contiguously (in any sort direction, null ordering, or key permutation, including
   * `sameOrderExpressions` aliases), or `None` if `childOrdering` does not group `partitionSpec`.
   */
  private[execution] def groupedPrefixOrdering(
      partitionSpec: Seq[Expression],
      childOrdering: Seq[SortOrder]): Option[Seq[SortOrder]] = {
    if (partitionSpec.isEmpty || childOrdering.isEmpty) {
      return None
    }
    var remaining = partitionSpec
    var i = 0
    while (i < childOrdering.length && remaining.nonEmpty) {
      val so = childOrdering(i)
      val nextRemaining = remaining.filterNot(k => so.children.exists(k.semanticEquals))
      if (nextRemaining.length == remaining.length) {
        return None
      }
      remaining = nextRemaining
      i += 1
    }
    if (remaining.isEmpty) Some(childOrdering.take(i)) else None
  }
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
