package io.flashpoint

import java.io.ByteArrayOutputStream
import java.util.concurrent.ConcurrentHashMap
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, BindReferences, BloomFilterMightContain, DynamicPruningExpression, InSet, Literal}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, BuildSide}
import org.apache.spark.sql.catalyst.plans.{Inner, JoinType, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.Aggregate
import org.apache.spark.sql.catalyst.plans.physical.{BroadcastPartitioning, HashPartitioning, Partitioning}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{FileSourceScanExec, FilterExec, InputAdapter, LeafExecNode, SortExec, SparkPlan, TakeOrderedAndProjectExec, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.{AQEShuffleReadExec, BroadcastQueryStageExec, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.aggregate.HashAggregateExec
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeExec, BroadcastExchangeLike, ENSURE_REQUIREMENTS, EnsureRequirements, Exchange, ReusedExchangeExec, ShuffleExchangeExec, ShuffleExchangeLike}
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, BroadcastKeyExtractor, HashJoin, HashedRelationBroadcastMode, SortMergeJoinExec}
import org.apache.spark.sql.types.{BinaryType, DateType, IntegerType, LongType, ShortType, StringType}
import org.apache.spark.util.sketch.BloomFilter
import scala.util.Try

object BroadcastStageCache {
  private val jvmCache = new ConcurrentHashMap[String, Broadcast[Any]]()
  private val exchangeCache = new ConcurrentHashMap[String, Exchange]()

  def get(key: String): Option[Broadcast[Any]] = Option(jvmCache.get(key))
  def put(key: String, bc: Broadcast[Any]): Unit = jvmCache.put(key, bc)
  def getExchange(key: String): Option[Exchange] = Option(exchangeCache.get(key))
  def putExchange(key: String, ex: Exchange): Unit = exchangeCache.put(key, ex)

  def clear(): Unit = {
    jvmCache.clear()
    exchangeCache.clear()
  }

  def normalizePlan(plan: SparkPlan): SparkPlan = plan.transformUp {
    case q: BroadcastQueryStageExec => q.broadcast
    case q: ShuffleQueryStageExec   => q.plan
    case r: ReusedExchangeExec      => r.child
    case w: WholeStageCodegenExec   => w.child
    case i: InputAdapter            => i.child
    case a: AQEShuffleReadExec      => a.child
    case sh: ShuffleExchangeExec =>
      sh.outputPartitioning match {
        case hp: HashPartitioning =>
          ShuffleExchangeExec(HashPartitioning(hp.expressions, 1), sh.child, sh.shuffleOrigin, None)
        case _ => sh
      }
  }

  def cacheKey(mode: Any, child: SparkPlan): String = {
    if (!child.collect { case p => p.expressions }.flatten.forall(_.deterministic)) {
      return s"nondet-${System.nanoTime()}"
    }
    val normChild = Try(normalizePlan(child)).getOrElse(child)
    val leafStamps = normChild.collect {
      case fs: FileSourceScanExec =>
        val filesStamp = Try {
          fs.relation.location.inputFiles.sorted.take(200).mkString(",")
        }.getOrElse(fs.nodeName)
        val filterStamp = fs.partitionFilters.map(_.canonicalized.toString).mkString("&")
        s"scan[${fs.relation.location.getClass.getSimpleName}:${filesStamp.hashCode}:${filterStamp.hashCode}]"
      case l: LeafExecNode =>
        l.simpleStringWithNodeId().replaceAll("#\\d+L?", "#")
    }
    val schemaStamp = child.output.map(a => s"${a.dataType.simpleString}:${a.nullable}").mkString(",")
    val norm = Try(normChild.canonicalized.toString.replaceAll("\\[plan_id=\\d+\\]", ""))
      .getOrElse(normChild.collect { case n => n.nodeName }.mkString("->"))
    val modeKey = Try(mode.asInstanceOf[{ def canonicalized: Any }].canonicalized.toString).getOrElse(mode.toString)
    val confStamp = Try {
      val conf = org.apache.spark.sql.internal.SQLConf.get
      s"tz=${conf.sessionLocalTimeZone}|ansi=${conf.ansiEnabled}|cs=${conf.caseSensitiveAnalysis}"
    }.getOrElse("")
    s"$modeKey::${leafStamps.mkString("|")}::$schemaStamp::$confStamp::${norm.take(240)}"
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

private object PlanGuards {
  private val scalarSmallKeyTypes = Set[org.apache.spark.sql.types.DataType](IntegerType, LongType, ShortType, DateType)

  def isCometOwned(plan: SparkPlan): Boolean =
    plan.find(_.nodeName.startsWith("Comet")).isDefined

  def isCometSession(spark: SparkSession): Boolean =
    FlashpointConf.bool(spark, "spark.comet.enabled") &&
      FlashpointConf.bool(spark, "spark.comet.exec.enabled")

  def isAggregateNode(plan: SparkPlan): Boolean =
    plan.find(n => n.isInstanceOf[HashAggregateExec] || n.nodeName.contains("HashAggregate")).isDefined

  private def leafInputBytes(plan: SparkPlan): Long =
    plan.collect {
      case l: LeafExecNode =>
        l.logicalLink.flatMap(lp => Try(lp.stats.sizeInBytes.toLong).toOption).getOrElse(0L)
    }.sum

  def isSafeDirectBuild(stream: SparkPlan, build: SparkPlan, maxBytes: Long, cometGuard: Boolean): Boolean = {
    if (!isAggregateNode(build)) return false
    if (cometGuard && isCometOwned(build)) return false

    val estBytes = build.logicalLink.flatMap(lp => Try(lp.stats.sizeInBytes.toLong).toOption)
    val aggOpt = build.logicalLink.collect { case a: Aggregate => a }.headOption
      .orElse(build.collectFirst { case a if a.logicalLink.exists(_.isInstanceOf[Aggregate]) => a.logicalLink.get.asInstanceOf[Aggregate] })

    val hasDistinct = aggOpt.exists(_.aggregateExpressions.exists(_.find {
      case ae: AggregateExpression => ae.isDistinct
      case _                       => false
    }.isDefined))

    val smallScalarAgg = aggOpt.exists { agg =>
      !hasDistinct &&
      agg.groupingExpressions.size <= 3 &&
      agg.groupingExpressions.forall(e => scalarSmallKeyTypes.contains(e.dataType))
    }

    val streamLeaf = leafInputBytes(stream)
    val buildLeaf = leafInputBytes(build)
    val asymmetricBuild = streamLeaf > 0L && buildLeaf > 0L && streamLeaf >= buildLeaf * 2L

    estBytes match {
      case Some(bytes) if bytes <= maxBytes => !hasDistinct
      case Some(_) => smallScalarAgg && (!cometGuard || asymmetricBuild) && (asymmetricBuild || aggOpt.exists(_.groupingExpressions.size <= 2))
      case None    => smallScalarAgg && (!cometGuard || asymmetricBuild)
    }
  }
}

case class DirectBroadcastRule(spark: SparkSession) extends Rule[SparkPlan] {
  private def stripJoinShuffle(plan: SparkPlan): SparkPlan = plan match {
    case SortExec(_, false, ShuffleExchangeExec(_, grandChild, ENSURE_REQUIREMENTS, _), _) => grandChild
    case SortExec(_, false, child, _)                                                      => child
    case ShuffleExchangeExec(_, grandChild, ENSURE_REQUIREMENTS, _)                        => grandChild
    case s                                                                                 => s
  }

  private def stripBuildSort(plan: SparkPlan): SparkPlan = plan match {
    case SortExec(_, false, child, _) => child
    case s                            => s
  }

  private def canBuildRight(jt: JoinType): Boolean =
    jt == Inner || jt == LeftOuter || jt == LeftSemi || jt == LeftAnti

  private def canBuildLeft(jt: JoinType): Boolean =
    jt == Inner || jt == RightOuter

  override def apply(plan: SparkPlan): SparkPlan = {
    FlashpointTelemetryHook.ensureAttached(spark)
    org.apache.spark.FlashpointMapStatusBridge.ensureWrappedIfInitialized(spark.sparkContext.getConf)
    if (!FlashpointConf.bool(spark, "spark.flashpoint.directBroadcastJoin")) return plan
    val maxMb = FlashpointConf.longVal(spark, "spark.flashpoint.directBroadcastMaxMb", 64L)
    val maxBytes = maxMb * 1024L * 1024L
    val cometGuard = PlanGuards.isCometSession(spark) && !FlashpointConf.bool(spark, "spark.flashpoint.forceBroadcastWithComet")

    val rewritten = plan.transformUp {
      case smj @ SortMergeJoinExec(lKeys, rKeys, jt, cond, left, right, _) =>
        val allowRight = canBuildRight(jt) && PlanGuards.isSafeDirectBuild(left, right, maxBytes, cometGuard)
        val allowLeft = !allowRight && canBuildLeft(jt) && PlanGuards.isSafeDirectBuild(right, left, maxBytes, cometGuard)
        if (allowRight && (!cometGuard || !PlanGuards.isCometOwned(left))) {
          val rightBuild = stripBuildSort(right)
          val rewrittenKeys = HashJoin.rewriteKeyExpr(rKeys)
          val mode = HashedRelationBroadcastMode(BindReferences.bindReferences(rewrittenKeys, rightBuild.output), isNullAware = false)
          BroadcastHashJoinExec(lKeys, rKeys, jt, BuildRight, cond, stripJoinShuffle(left), BroadcastExchangeExec(mode, rightBuild), isNullAwareAntiJoin = false)
        } else if (allowLeft && (!cometGuard || !PlanGuards.isCometOwned(right))) {
          val leftBuild = stripBuildSort(left)
          val rewrittenKeys = HashJoin.rewriteKeyExpr(lKeys)
          val mode = HashedRelationBroadcastMode(BindReferences.bindReferences(rewrittenKeys, leftBuild.output), isNullAware = false)
          BroadcastHashJoinExec(lKeys, rKeys, jt, BuildLeft, cond, BroadcastExchangeExec(mode, leftBuild), stripJoinShuffle(right), isNullAwareAntiJoin = false)
        } else {
          smj
        }
    }
    if (rewritten.fastEquals(plan)) plan else EnsureRequirements().apply(rewritten)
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
    case p                            => p
  }

  private def toBroadcastJoin(
      lk: Seq[org.apache.spark.sql.catalyst.expressions.Expression],
      rk: Seq[org.apache.spark.sql.catalyst.expressions.Expression],
      jt: JoinType,
      cond: Option[org.apache.spark.sql.catalyst.expressions.Expression],
      left: SparkPlan,
      right: SparkPlan,
      buildSide: BuildSide
  ): BroadcastHashJoinExec = {
    val (streamPlan, buildRaw, buildKeys) = buildSide match {
      case BuildRight => (unwrapStageOrSort(left), unwrapStageOrSort(right), rk)
      case BuildLeft  => (unwrapStageOrSort(right), unwrapStageOrSort(left), lk)
    }
    val rewrittenKeys = HashJoin.rewriteKeyExpr(buildKeys)
    val mode = HashedRelationBroadcastMode(
      BindReferences.bindReferences(rewrittenKeys, buildRaw.output),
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
    val cometGuard = PlanGuards.isCometSession(spark) && !FlashpointConf.bool(spark, "spark.flashpoint.forceBroadcastWithComet")

    plan.transformUp {
      case smj @ SortMergeJoinExec(lk, rk, jt, cond, left, right, _)
          if !cometGuard || (!PlanGuards.isCometOwned(left) && !PlanGuards.isCometOwned(right)) =>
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
  private def extractMode(ex: SparkPlan): Option[Any] =
    Try(ex.getClass.getMethod("mode").invoke(ex)).toOption

  private def swapBuildLeaf(be: BroadcastExchangeExec): Option[CachedBroadcastLeafExec] =
    be.mode match {
      case mode: HashedRelationBroadcastMode =>
        val key = BroadcastStageCache.cacheKey(mode, be.child)
        BroadcastStageCache.get(key).map { cached =>
          println(s"[FP-SWAP-HIT] ${key.hashCode}")
          CachedBroadcastLeafExec(be.output, mode, cached, s"hash=${key.hashCode}")
        }
      case _ => None
    }

  override def apply(plan: SparkPlan): SparkPlan = {
    if (!FlashpointConf.bool(spark, "spark.flashpoint.reuseBroadcast")) return plan
    plan.transformUp {
      case BroadcastHashJoinExec(lk, rk, jt, BuildRight, cond, left, be: BroadcastExchangeExec, isNullAware) =>
        swapBuildLeaf(be) match {
          case Some(leaf) => BroadcastHashJoinExec(lk, rk, jt, BuildRight, cond, left, leaf, isNullAware)
          case None       => BroadcastHashJoinExec(lk, rk, jt, BuildRight, cond, left, be, isNullAware)
        }
      case BroadcastHashJoinExec(lk, rk, jt, BuildLeft, cond, be: BroadcastExchangeExec, right, isNullAware) =>
        swapBuildLeaf(be) match {
          case Some(leaf) => BroadcastHashJoinExec(lk, rk, jt, BuildLeft, cond, leaf, right, isNullAware)
          case None       => BroadcastHashJoinExec(lk, rk, jt, BuildLeft, cond, be, right, isNullAware)
        }
      case be: Exchange if be.isInstanceOf[BroadcastExchangeLike] && be.nodeName.contains("CometBroadcastExchange") =>
        val childPlan = be.children.headOption.getOrElse(be)
        val cachedOpt = extractMode(be).flatMap { mode =>
          val key = BroadcastStageCache.cacheKey(mode, childPlan)
          BroadcastStageCache.getExchange(key).map(ex => (key, ex))
        }
        cachedOpt match {
          case Some((key, cachedEx)) =>
            println(s"[FP-COMET-SWAP-HIT] ${key.hashCode}")
            ReusedExchangeExec(be.output, cachedEx)
          case None => be
        }
    }
  }
}

case class ReuseBroadcastCaptureRule(spark: SparkSession) extends Rule[SparkPlan] {
  private def extractMode(ex: SparkPlan): Option[Any] =
    Try(ex.getClass.getMethod("mode").invoke(ex)).toOption

  override def apply(plan: SparkPlan): SparkPlan = {
    if (!FlashpointConf.bool(spark, "spark.flashpoint.reuseBroadcast")) return plan
    val maxCacheBytes = FlashpointConf.longVal(spark, "spark.flashpoint.reuseBroadcastMaxMb", 512L) * 1024L * 1024L
    plan.foreach {
      case bq: BroadcastQueryStageExec if bq.isMaterialized =>
        bq.broadcast match {
          case be @ BroadcastExchangeExec(mode: HashedRelationBroadcastMode, child) =>
            val dataBytes = be.metrics.get("dataSize").map(_.value).getOrElse(0L)
            if (dataBytes <= maxCacheBytes) {
              val key = BroadcastStageCache.cacheKey(mode, child)
              if (BroadcastStageCache.get(key).isEmpty) {
                Try(be.executeBroadcast[Any]()).foreach(BroadcastStageCache.put(key, _))
              }
            }
          case be: Exchange if be.nodeName.contains("CometBroadcastExchange") =>
            val dataBytes = be.metrics.get("dataSize").map(_.value).getOrElse(0L)
            if (dataBytes <= maxCacheBytes) {
              val childPlan = be.children.headOption.getOrElse(be)
              extractMode(be).foreach { mode =>
                val key = BroadcastStageCache.cacheKey(mode, childPlan)
                if (BroadcastStageCache.getExchange(key).isEmpty) {
                  Try(be.asInstanceOf[BroadcastExchangeLike].executeBroadcast[Any]()).foreach { _ =>
                    BroadcastStageCache.putExchange(key, be)
                  }
                }
              }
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

  private val supportedScalarInSet = Set[org.apache.spark.sql.types.DataType](
    LongType, IntegerType, ShortType, DateType, StringType
  )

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
      payload: Either[Set[Any], (Boolean, Literal)]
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
            val inSet = InSet(scanAttr, keySet)
            if (isPart) {
              val dpp = DynamicPruningExpression(inSet)
              if (scan.partitionFilters.exists(_.semanticEquals(dpp))) scan
              else scan.copy(partitionFilters = scan.partitionFilters :+ dpp)
            } else {
              if (scan.dataFilters.exists(_.semanticEquals(inSet))) scan
              else FilterExec(inSet, scan.copy(dataFilters = scan.dataFilters :+ inSet))
            }
          case Right((true, bfLiteral)) =>
            FilterExec(BloomFilterMightContain(bfLiteral, scanAttr), scan)
          case Right((false, bfLiteral)) =>
            FilterExec(BloomFilterMightContain(bfLiteral, org.apache.spark.sql.catalyst.expressions.Cast(scanAttr, LongType)), scan)
        }

      case FilterExec(cond, inner @ FilterExec(innerCond, _)) if cond.semanticEquals(innerCond) =>
        inner
    }
  }

  private def buildFilterPayload(
      stage: BroadcastQueryStageExec,
      keyType: org.apache.spark.sql.types.DataType
  ): Option[Either[Set[Any], (Boolean, Literal)]] = {
    BroadcastKeyExtractor.extractScalarKeys(stage, keyType, maxInSetSize) match {
      case Some(Left(true)) => Some(Left(Set.empty[Any]))
      case Some(Right(keys)) => Some(Left(keys.toSet))
      case None if keyType == LongType || keyType == IntegerType =>
        val isLong = keyType == LongType
        BroadcastKeyExtractor.extractIntegralKeys(stage, isLong, maxBloomRows) match {
          case Some(Left(true)) => Some(Left(Set.empty[Any]))
          case Some(Right(keys)) if keys.length <= maxBloomRows =>
            val bf = BloomFilter.create(math.max(1L, keys.length.toLong), bloomFpp)
            keys.foreach(bf.putLong)
            val baos = new ByteArrayOutputStream()
            bf.writeTo(baos)
            Some(Right((isLong, Literal.create(baos.toByteArray, BinaryType))))
          case _ => None
        }
      case _ => None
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
                supportedScalarInSet.contains(bKey.dataType) &&
                bKey.dataType == sKey.dataType &&
                !PlanGuards.isCometOwned(streamPlan) =>
            buildFilterPayload(stage, bKey.dataType) match {
              case Some(payload) =>
                val newStream = injectFilterOntoScan(streamPlan, sKey, payload)
                println(s"[FP-RUNTIME-FILTER] pushed filter onto ${sKey.name} (${bKey.dataType.simpleString})")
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
    extensions.injectOptimizerRule(FastRegexExtractRule)
    extensions.injectOptimizerRule(ParquetStatsBitmaskDistinctRule)
    extensions.injectOptimizerRule(TimestampBucketHoistRule)
    extensions.injectOptimizerRule(SelfJoinAggregateCollapseRule)
    extensions.injectOptimizerRule(EagerRangeAggRule)
    extensions.injectOptimizerRule(RangeBucketOptimizerRule)
    extensions.injectRuntimeOptimizerRule(AqoraLogicalBushyRule)
    extensions.injectPlannerStrategy(RangePrefixAggStrategy)
    extensions.injectQueryStagePrepRule(DirectBroadcastRule)
    extensions.injectQueryStagePrepRule(ReuseBroadcastSwapRule)
    extensions.injectQueryStagePrepRule(SmallShufflePartitionRule)
    extensions.injectQueryStageOptimizerRule(ReuseBroadcastCaptureRule)
    extensions.injectQueryStageOptimizerRule(RuntimeAqeBroadcastSwitchRule)
    extensions.injectQueryStageOptimizerRule(AqoraBushyJoinOrderRule)
    extensions.injectQueryStageOptimizerRule(RuntimeBroadcastFilterRule(_))
  }
}
