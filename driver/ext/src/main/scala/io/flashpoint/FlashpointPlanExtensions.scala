package io.flashpoint

import java.io.ByteArrayOutputStream
import java.util.concurrent.ConcurrentHashMap
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, BindReferences, BloomFilterMightContain, DynamicPruningExpression, InSet, Literal}
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight}
import org.apache.spark.sql.catalyst.plans.{Inner, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.plans.physical.{BroadcastPartitioning, HashPartitioning, Partitioning}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{ColumnarToRowExec, FileSourceScanExec, FilterExec, InputAdapter, LeafExecNode, SortExec, SparkPlan, TakeOrderedAndProjectExec, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.{AQEShuffleReadExec, BroadcastQueryStageExec, QueryStageExec, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.aggregate.HashAggregateExec
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeExec, ENSURE_REQUIREMENTS, ShuffleExchangeExec}
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, BroadcastKeyExtractor, HashedRelationBroadcastMode, SortMergeJoinExec}
import org.apache.spark.sql.types.{BinaryType, IntegerType, LongType}
import org.apache.spark.util.sketch.BloomFilter
import scala.util.Try

object BroadcastStageCache {
  private val cache = new ConcurrentHashMap[String, Broadcast[Any]]()
  def get(key: String): Option[Broadcast[Any]] = Option(cache.get(key))
  def put(key: String, bc: Broadcast[Any]): Unit = cache.put(key, bc)
  def clear(): Unit = cache.clear()

  def normalizePlan(plan: SparkPlan): SparkPlan = plan.transformUp {
    case q: BroadcastQueryStageExec => q.broadcast
    case w: WholeStageCodegenExec => w.child
    case i: InputAdapter => i.child
    case a: AQEShuffleReadExec => a.child
    case sh: ShuffleExchangeExec => sh.outputPartitioning match {
      case hp: HashPartitioning => ShuffleExchangeExec(HashPartitioning(hp.expressions, 1), sh.child, sh.shuffleOrigin, None)
      case _ => sh
    }
  }

  def cacheKey(mode: HashedRelationBroadcastMode, child: SparkPlan): String = {
    val normChild = Try(normalizePlan(child)).getOrElse(child)
    val scans = normChild.collect { case l: LeafExecNode => l.simpleStringWithNodeId().replaceAll("#\\d+L?", "#") }
    val norm = Try(normChild.canonicalized.toString.replaceAll("\\[plan_id=\\d+\\]", ""))
      .getOrElse(normChild.collect { case n => n.nodeName }.mkString("->"))
    val modeKey = Try(mode.canonicalized.toString).getOrElse(mode.toString)
    s"$modeKey::${scans.mkString("|")}::${norm.take(240)}"
  }
}

case class CachedBroadcastLeafExec(
    outputAttrs: Seq[Attribute],
    mode: HashedRelationBroadcastMode,
    cachedBroadcast: Broadcast[Any],
    cacheTag: String
) extends LeafExecNode {
  override def output: Seq[Attribute] = outputAttrs
  override def outputPartitioning: Partitioning = BroadcastPartitioning(mode)
  override def simpleString(maxFields: Int): String = s"CachedBroadcastLeafExec [$cacheTag]"
  override protected def doExecute(): RDD[InternalRow] =
    throw new UnsupportedOperationException("CachedBroadcastLeafExec only supports doExecuteBroadcast")
  override def doExecuteBroadcast[T](): Broadcast[T] =
    cachedBroadcast.asInstanceOf[Broadcast[T]]
}

case class DirectBroadcastRule(spark: SparkSession) extends Rule[SparkPlan] {
  private def hasAggregate(plan: SparkPlan): Boolean =
    plan.find(n => n.isInstanceOf[HashAggregateExec] || n.nodeName.contains("HashAggregate")).isDefined

  private def stripJoinShuffle(plan: SparkPlan): SparkPlan = plan match {
    case SortExec(_, false, ShuffleExchangeExec(_, grandChild, ENSURE_REQUIREMENTS, _), _) =>
      grandChild
    case SortExec(_, false, child, _) =>
      child
    case ShuffleExchangeExec(_, grandChild, ENSURE_REQUIREMENTS, _) =>
      grandChild
    case s => s
  }

  private def stripRightSort(plan: SparkPlan): SparkPlan = plan match {
    case SortExec(_, false, child, _) => child
    case s => s
  }

  override def apply(plan: SparkPlan): SparkPlan = {
    FlashpointTelemetryHook.ensureAttached(spark)
    if (!FlashpointConf.bool(spark, "spark.flashpoint.directBroadcastJoin")) return plan
    plan.transformUp {
      case SortMergeJoinExec(leftKeys, rightKeys, jt, cond, left, right, _)
          if (jt == Inner || jt == LeftOuter || jt == LeftSemi || jt == LeftAnti) && hasAggregate(right) =>
        val leftStream = stripJoinShuffle(left)
        val rightBuild = stripRightSort(right)
        val mode = HashedRelationBroadcastMode(
          BindReferences.bindReferences(rightKeys, rightBuild.output),
          isNullAware = false
        )
        val bx = BroadcastExchangeExec(mode, rightBuild)
        BroadcastHashJoinExec(
          leftKeys,
          rightKeys,
          jt,
          BuildRight,
          cond,
          leftStream,
          bx,
          isNullAwareAntiJoin = false
        )
    }
  }
}

case class RuntimeAqeBroadcastSwitchRule(spark: SparkSession) extends Rule[SparkPlan] {
  private def materializedBytes(plan: SparkPlan): Option[Long] = plan match {
    case SortExec(_, false, AQEShuffleReadExec(sq: ShuffleQueryStageExec, _), _) if sq.isMaterialized =>
      sq.mapStats.map(_.bytesByPartitionId.sum)
    case SortExec(_, false, sq: ShuffleQueryStageExec, _) if sq.isMaterialized =>
      sq.mapStats.map(_.bytesByPartitionId.sum)
    case AQEShuffleReadExec(sq: ShuffleQueryStageExec, _) if sq.isMaterialized =>
      sq.mapStats.map(_.bytesByPartitionId.sum)
    case sq: ShuffleQueryStageExec if sq.isMaterialized =>
      sq.mapStats.map(_.bytesByPartitionId.sum)
    case _ => None
  }

  private def unwrapStageOrSort(plan: SparkPlan): SparkPlan = plan match {
    case SortExec(_, false, child, _) => child
    case p => p
  }

  private def toBroadcastJoin(
      lk: Seq[org.apache.spark.sql.catalyst.expressions.Expression],
      rk: Seq[org.apache.spark.sql.catalyst.expressions.Expression],
      jt: org.apache.spark.sql.catalyst.plans.JoinType,
      cond: Option[org.apache.spark.sql.catalyst.expressions.Expression],
      left: SparkPlan,
      right: SparkPlan,
      buildSide: org.apache.spark.sql.catalyst.optimizer.BuildSide
  ): BroadcastHashJoinExec = {
    val (streamPlan, buildRaw, buildKeys) = buildSide match {
      case BuildRight => (unwrapStageOrSort(left), unwrapStageOrSort(right), rk)
      case BuildLeft  => (unwrapStageOrSort(right), unwrapStageOrSort(left), lk)
    }
    val mode = HashedRelationBroadcastMode(
      BindReferences.bindReferences(buildKeys, buildRaw.output),
      isNullAware = false
    )
    val bx = BroadcastExchangeExec(mode, buildRaw)
    buildSide match {
      case BuildRight => BroadcastHashJoinExec(lk, rk, jt, BuildRight, cond, streamPlan, bx, isNullAwareAntiJoin = false)
      case BuildLeft  => BroadcastHashJoinExec(lk, rk, jt, BuildLeft, cond, bx, streamPlan, isNullAwareAntiJoin = false)
    }
  }

  override def apply(plan: SparkPlan): SparkPlan = {
    val autoEnabled = FlashpointConf.bool(spark, "spark.flashpoint.autoTelemetry")
    val explicitMb = FlashpointConf.longVal(spark, "spark.flashpoint.runtimeBroadcastMb")
    val limitMb = if (explicitMb > 0) explicitMb else if (autoEnabled) 96L else 0L
    if (limitMb <= 0) return plan
    val maxBytes = limitMb * 1024L * 1024L
    plan.transformUp {
      case smj @ SortMergeJoinExec(lk, rk, jt, cond, left, right, _) =>
        val rightSmall = (jt == Inner || jt == LeftOuter || jt == LeftSemi || jt == LeftAnti) &&
          materializedBytes(right).exists(_ <= maxBytes)
        val leftSmall = (jt == Inner || jt == RightOuter) &&
          materializedBytes(left).exists(_ <= maxBytes)
        if (rightSmall && (!leftSmall || materializedBytes(right).getOrElse(Long.MaxValue) <= materializedBytes(left).getOrElse(Long.MaxValue))) {
          toBroadcastJoin(lk, rk, jt, cond, left, right, BuildRight)
        } else if (leftSmall) {
          toBroadcastJoin(lk, rk, jt, cond, left, right, BuildLeft)
        } else {
          smj
        }
    }
  }
}

case class ReuseBroadcastSwapRule(spark: SparkSession) extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = {
    if (!FlashpointConf.bool(spark, "spark.flashpoint.reuseBroadcast")) return plan
    plan.transformUp {
      case BroadcastHashJoinExec(lk, rk, jt, BuildRight, cond, left, be @ BroadcastExchangeExec(mode: HashedRelationBroadcastMode, child), isNullAware) =>
        val key = BroadcastStageCache.cacheKey(mode, child)
        BroadcastStageCache.get(key) match {
          case Some(cached) =>
            println(s"[FP-SWAP-HIT] ${key.hashCode}")
            val leaf = CachedBroadcastLeafExec(be.output, mode, cached, s"hash=${key.hashCode}")
            BroadcastHashJoinExec(lk, rk, jt, BuildRight, cond, left, leaf, isNullAware)
          case None =>
            BroadcastHashJoinExec(lk, rk, jt, BuildRight, cond, left, be, isNullAware)
        }
      case BroadcastHashJoinExec(lk, rk, jt, BuildLeft, cond, be @ BroadcastExchangeExec(mode: HashedRelationBroadcastMode, child), right, isNullAware) =>
        val key = BroadcastStageCache.cacheKey(mode, child)
        BroadcastStageCache.get(key) match {
          case Some(cached) =>
            println(s"[FP-SWAP-HIT] ${key.hashCode}")
            val leaf = CachedBroadcastLeafExec(be.output, mode, cached, s"hash=${key.hashCode}")
            BroadcastHashJoinExec(lk, rk, jt, BuildLeft, cond, leaf, right, isNullAware)
          case None =>
            BroadcastHashJoinExec(lk, rk, jt, BuildLeft, cond, be, right, isNullAware)
        }
    }
  }
}

case class ReuseBroadcastCaptureRule(spark: SparkSession) extends Rule[SparkPlan] {
  override def apply(plan: SparkPlan): SparkPlan = {
    if (!FlashpointConf.bool(spark, "spark.flashpoint.reuseBroadcast")) return plan
    plan.foreach {
      case bq: BroadcastQueryStageExec if bq.isMaterialized =>
        println(s"[FP-CAPTURE] materialized broadcast!")
        bq.broadcast match {
          case be @ BroadcastExchangeExec(mode: HashedRelationBroadcastMode, child) =>
            val key = BroadcastStageCache.cacheKey(mode, child)
            if (BroadcastStageCache.get(key).isEmpty) {
              BroadcastStageCache.put(key, be.executeBroadcast[Any]())
            }
          case _ => ()
        }
      case _ => ()
    }
    plan
  }
}

case class RuntimeBroadcastFilterRule(
    spark: SparkSession,
    maxInSetSize: Int = 256,
    maxBloomRows: Long = 100000L,
    bloomFpp: Double = 0.01
) extends Rule[SparkPlan] {

  private def isSafeToFilterStreamSide(bhj: BroadcastHashJoinExec): Boolean =
    (bhj.joinType, bhj.buildSide) match {
      case (Inner, _)              => true
      case (LeftSemi, BuildRight)  => true
      case (RightOuter, BuildLeft) => true
      case _                       => false
    }

  private def injectFilterOntoScan(
      streamPlan: SparkPlan,
      streamKey: AttributeReference,
      keyTypeIsLong: Boolean,
      payload: Either[Set[Any], Literal]
  ): SparkPlan = {
    streamPlan.transformUp {
      case scan: FileSourceScanExec if scan.output.exists(_.exprId == streamKey.exprId) =>
        val scanAttr = scan.output.find(_.exprId == streamKey.exprId).get
        val isPart = scan.relation.partitionSchema.fieldNames.contains(scanAttr.name)

        payload match {
          case Left(keySet) if keySet.isEmpty =>
            val falsePred = Literal.FalseLiteral
            if (isPart) {
              val dpp = DynamicPruningExpression(falsePred)
              if (scan.partitionFilters.exists(_.semanticEquals(dpp))) scan
              else scan.copy(partitionFilters = scan.partitionFilters :+ dpp)
            } else {
              FilterExec(falsePred, scan)
            }
          case Left(keySet) =>
            val typedSet: Set[Any] =
              if (keyTypeIsLong) keySet else keySet.map(_.asInstanceOf[Long].toInt)
            val inSet = InSet(scanAttr, typedSet)
            if (isPart) {
              val dpp = DynamicPruningExpression(inSet)
              if (scan.partitionFilters.exists(_.semanticEquals(dpp))) scan
              else scan.copy(partitionFilters = scan.partitionFilters :+ dpp)
            } else {
              if (scan.dataFilters.exists(_.semanticEquals(inSet))) scan
              else FilterExec(inSet, scan.copy(dataFilters = scan.dataFilters :+ inSet))
            }
          case Right(bfLiteral) if keyTypeIsLong =>
            val pred = BloomFilterMightContain(bfLiteral, scanAttr)
            FilterExec(pred, scan)
          case Right(bfLiteral) =>
            val pred = BloomFilterMightContain(bfLiteral, org.apache.spark.sql.catalyst.expressions.Cast(scanAttr, LongType))
            FilterExec(pred, scan)
        }

      case outer @ FilterExec(cond, inner @ FilterExec(innerCond, _)) if cond.semanticEquals(innerCond) =>
        inner
    }
  }

  override def apply(plan: SparkPlan): SparkPlan = {
    if (!FlashpointConf.bool(spark, "spark.flashpoint.runtimeFilter")) return plan
    plan.transformDown {
      case bhj: BroadcastHashJoinExec if isSafeToFilterStreamSide(bhj) =>
        val (buildPlan, streamPlan, buildKeys, streamKeys) = bhj.buildSide match {
          case BuildRight => (bhj.right, bhj.left, bhj.rightKeys, bhj.leftKeys)
          case BuildLeft  => (bhj.left, bhj.right, bhj.leftKeys, bhj.rightKeys)
        }
        (buildPlan, buildKeys, streamKeys) match {
          case (stage: BroadcastQueryStageExec, Seq(bKey), Seq(sKey: AttributeReference))
              if stage.isMaterialized &&
                (bKey.dataType == LongType || bKey.dataType == IntegerType) &&
                bKey.dataType == sKey.dataType =>
            val isLong = bKey.dataType == LongType
            val prunedOpt = BroadcastKeyExtractor.extractIntegralKeys(stage, isLong, maxBloomRows) match {
              case Some(Left(true)) =>
                Some(injectFilterOntoScan(streamPlan, sKey, isLong, Left(Set.empty[Any])))
              case Some(Right(keys)) if keys.length <= maxInSetSize =>
                Some(injectFilterOntoScan(streamPlan, sKey, isLong, Left(keys.toSet[Any])))
              case Some(Right(keys)) if keys.length <= maxBloomRows =>
                val bf = BloomFilter.create(math.max(1L, keys.length.toLong), bloomFpp)
                keys.foreach(bf.putLong)
                val baos = new ByteArrayOutputStream()
                bf.writeTo(baos)
                val bfLit = Literal.create(baos.toByteArray, BinaryType)
                Some(injectFilterOntoScan(streamPlan, sKey, isLong, Right(bfLit)))
              case _ => None
            }
            prunedOpt match {
              case Some(newStream) =>
                println(s"[FP-RUNTIME-FILTER] pushed filter onto ${sKey.name}")
                bhj.buildSide match {
                  case BuildRight => bhj.copy(left = newStream)
                  case BuildLeft  => bhj.copy(right = newStream)
                }
              case None => bhj
            }
          case _ => bhj
        }
    }
  }
}

case class SmallShufflePartitionRule(spark: SparkSession) extends Rule[SparkPlan] {
  private def tightenIsolatedAgg(plan: SparkPlan, target: Int): SparkPlan = plan match {
    case agg: HashAggregateExec =>
      agg.child match {
        case sh @ ShuffleExchangeExec(hp: HashPartitioning, aggChild: HashAggregateExec, origin, _)
            if hp.numPartitions > target =>
          val newShuf = ShuffleExchangeExec(HashPartitioning(hp.expressions, target), aggChild, origin, None)
          agg.withNewChildren(Seq(newShuf))
        case _ => agg
      }
    case other => other
  }

  override def apply(plan: SparkPlan): SparkPlan = {
    val target = FlashpointConf.intVal(spark, "spark.flashpoint.tightShufflePartitions")
    if (target <= 0) return plan
    plan.transformUp {
      case be @ BroadcastExchangeExec(_, child) =>
        val updated = child.transformDown {
          case agg: HashAggregateExec => tightenIsolatedAgg(agg, target)
        }
        if (updated.fastEquals(child)) be else be.copy(child = updated)
      case top: TakeOrderedAndProjectExec =>
        val updated = tightenIsolatedAgg(top.child, target)
        if (updated.fastEquals(top.child)) top else top.withNewChildren(Seq(updated))
    }
  }
}

class FlashpointPlanExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectOptimizerRule(RangeBucketOptimizerRule)
    extensions.injectQueryStagePrepRule(DirectBroadcastRule)
    extensions.injectQueryStagePrepRule(ReuseBroadcastSwapRule)
    extensions.injectQueryStagePrepRule(SmallShufflePartitionRule)
    extensions.injectQueryStageOptimizerRule(ReuseBroadcastCaptureRule)
    extensions.injectQueryStageOptimizerRule(RuntimeAqeBroadcastSwitchRule)
    extensions.injectQueryStageOptimizerRule(RuntimeBroadcastFilterRule(_))
  }
}
