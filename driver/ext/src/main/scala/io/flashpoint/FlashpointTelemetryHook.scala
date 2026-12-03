package io.flashpoint

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicReference
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Expression, GreaterThan, GreaterThanOrEqual, LessThan, LessThanOrEqual, TimeAdd}
import org.apache.spark.sql.execution.{QueryExecution, SortExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, BroadcastQueryStageExec, QueryStageExec}
import org.apache.spark.sql.execution.aggregate.HashAggregateExec
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeExec, BroadcastExchangeLike, Exchange, ShuffleExchangeExec, ShuffleExchangeLike}
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, BroadcastNestedLoopJoinExec, HashedRelationBroadcastMode, SortMergeJoinExec}
import org.apache.spark.sql.util.QueryExecutionListener
import scala.util.Try

object FlashpointConf {
  def bool(spark: SparkSession, key: String, default: Boolean = false): Boolean =
    Try(spark.conf.get(key, default.toString).trim.toBoolean).getOrElse(default)

  def intVal(spark: SparkSession, key: String, default: Int = 0): Int =
    Try(spark.conf.get(key, default.toString).trim.toInt).getOrElse(default)

  def longVal(spark: SparkSession, key: String, default: Long = 0L): Long =
    Try(spark.conf.get(key, default.toString).trim.toLong).getOrElse(default)
}

case class TelemetrySnapshot(
    wallMs: Double,
    sortMs: Long,
    aggMs: Long,
    shuffleWrittenMb: Double,
    spillMb: Double,
    bottleneck: String,
    armed: Seq[String]
) {
  def toJson: String = {
    val armedJson = armed.map(s => s"\"$s\"").mkString("[", ",", "]")
    s"""{"wall_ms":$wallMs,"sort_ms":$sortMs,"agg_ms":$aggMs,"shuffle_written_mb":$shuffleWrittenMb,"spill_mb":$spillMb,"bottleneck":"$bottleneck","armed":$armedJson}"""
  }
}

/** Hooks Spark SQL QueryExecution telemetry to identify bottleneck operators and
 *  automatically arm BroadcastStageCache, DirectBroadcast, RangeBucket, and tight shuffle hooks.
 */
object FlashpointTelemetryHook {
  private val attachedSessions = new ConcurrentHashMap[Int, java.lang.Boolean]()
  private val lastSnapshotRef = new AtomicReference[TelemetrySnapshot](
    TelemetrySnapshot(0.0, 0L, 0L, 0.0, 0.0, "none", Nil)
  )
  private val maxCacheBytes = 128L * 1024L * 1024L

  def lastSnapshot: TelemetrySnapshot = lastSnapshotRef.get()

  def ensureAttached(spark: SparkSession): Unit = {
    val key = System.identityHashCode(spark)
    if (attachedSessions.putIfAbsent(key, java.lang.Boolean.TRUE) == null) {
      spark.listenerManager.register(new TelemetryListener(spark))
    }
  }

  private def flattenPlan(plan: SparkPlan): Seq[SparkPlan] = {
    val buf = scala.collection.mutable.ArrayBuffer.empty[SparkPlan]
    val seen = new java.util.IdentityHashMap[SparkPlan, java.lang.Boolean]()
    def visit(node: SparkPlan): Unit = {
      if (node == null || seen.containsKey(node)) return
      seen.put(node, java.lang.Boolean.TRUE)
      buf += node
      node match {
        case a: AdaptiveSparkPlanExec =>
          visit(a.executedPlan)
          visit(a.initialPlan)
        case q: QueryStageExec =>
          visit(q.plan)
        case ex: Exchange =>
          ex.children.foreach(visit)
        case _ => ()
      }
      node.children.foreach(visit)
    }
    visit(plan)
    buf.toSeq
  }

  private def metricVal(node: SparkPlan, names: String*): Long =
    names.view.flatMap(n => node.metrics.get(n)).map(_.value).find(_ >= 0L).getOrElse(0L)

  private def pickBottleneck(
      hasBnlj: Boolean,
      sortMs: Long,
      aggMs: Long,
      shuffleBytes: Long
  ): String = {
    if (hasBnlj) "BroadcastNestedLoopJoin"
    else if (sortMs >= aggMs && sortMs > 100L) "SortExec"
    else if (aggMs > 100L) "HashAggregate"
    else if (shuffleBytes > 0L) "ShuffleExchange"
    else "Scan"
  }

  private def warmBroadcastStageCache(spark: SparkSession, nodes: Seq[SparkPlan]): Int = {
    val cacheCap = FlashpointConf.longVal(spark, "spark.flashpoint.reuseBroadcastMaxMb", 512L) * 1024L * 1024L
    var cached = 0
    nodes.foreach {
      case bq: BroadcastQueryStageExec if bq.isMaterialized =>
        bq.broadcast match {
          case be @ BroadcastExchangeExec(mode: HashedRelationBroadcastMode, child) =>
            val dataBytes = metricVal(be, "dataSize")
            if (dataBytes <= cacheCap) {
              val key = BroadcastStageCache.cacheKey(mode, child)
              if (BroadcastStageCache.get(key).isEmpty) {
                Try(be.executeBroadcast[Any]()).foreach { bc =>
                  BroadcastStageCache.put(key, bc)
                  cached += 1
                }
              }
            }
          case be: Exchange if be.isInstanceOf[BroadcastExchangeLike] && be.nodeName.contains("CometBroadcastExchange") =>
            val dataBytes = metricVal(be, "dataSize")
            if (dataBytes <= cacheCap) {
              val modeOpt = Try(be.getClass.getMethod("mode").invoke(be)).toOption
              val childPlan = be.children.headOption.getOrElse(be)
              modeOpt.foreach { mode =>
                val key = BroadcastStageCache.cacheKey(mode, childPlan)
                if (BroadcastStageCache.getExchange(key).isEmpty) {
                  Try(be.asInstanceOf[BroadcastExchangeLike].executeBroadcast[Any]()).foreach { _ =>
                    BroadcastStageCache.putExchange(key, be)
                    cached += 1
                  }
                }
              }
            }
          case _ => ()
        }
      case _ => ()
    }
    cached
  }

  private def hasRangeCondition(condOpt: Option[Expression]): Boolean =
    condOpt.exists { cond =>
      val hasTimeAdd = cond.find(_.isInstanceOf[TimeAdd]).isDefined
      val hasIneq = cond.find {
        case _: GreaterThan | _: GreaterThanOrEqual | _: LessThan | _: LessThanOrEqual => true
        case _ => false
      }.isDefined
      hasTimeAdd && hasIneq && !cond.toString.contains("_fp_bkt_")
    }

  private def hasRangeJoin(nodes: Seq[SparkPlan], planText: String): Boolean =
    nodes.exists {
      case _: BroadcastNestedLoopJoinExec => true
      case b: BroadcastHashJoinExec =>
        !b.leftKeys.exists(_.toString.contains("_fp_bkt_")) && hasRangeCondition(b.condition)
      case s: SortMergeJoinExec =>
        !s.leftKeys.exists(_.toString.contains("_fp_bkt_")) && hasRangeCondition(s.condition)
      case n if n.nodeName.contains("CometBroadcastHashJoin") || n.nodeName.contains("CometSortMergeJoin") =>
        val keysOk = Try(n.getClass.getMethod("leftKeys").invoke(n).asInstanceOf[Seq[Expression]])
          .map(!_.exists(_.toString.contains("_fp_bkt_"))).getOrElse(true)
        val condOpt = Try(n.getClass.getMethod("condition").invoke(n).asInstanceOf[Option[Expression]]).getOrElse(None)
        keysOk && hasRangeCondition(condOpt)
      case n => n.nodeName.contains("BroadcastNestedLoopJoin")
    } || planText.contains("BroadcastNestedLoopJoin")

  private def applyAutoTuning(
      spark: SparkSession,
      nodes: Seq[SparkPlan],
      planText: String,
      sortMs: Long,
      shuffleBytes: Long
  ): Seq[String] = {
    val armed = scala.collection.mutable.ArrayBuffer.empty[String]
    val conf = spark.conf

    if (hasRangeJoin(nodes, planText) && conf.get("spark.flashpoint.rangeEquiJoin", "false") != "true") {
      conf.set("spark.flashpoint.rangeEquiJoin", "true")
      armed += "rangeEquiJoin"
    }

    val hasSmj = nodes.exists(n => n.isInstanceOf[SortMergeJoinExec] || n.nodeName.contains("SortMergeJoin"))
    if (hasSmj && (sortMs >= 250L || shuffleBytes >= 16L * 1024L * 1024L)) {
      if (conf.get("spark.flashpoint.directBroadcastJoin", "false") != "true") {
        conf.set("spark.flashpoint.directBroadcastJoin", "true")
        armed += "directBroadcastJoin"
      }
      if (FlashpointConf.longVal(spark, "spark.flashpoint.runtimeBroadcastMb") <= 0L) {
        conf.set("spark.flashpoint.runtimeBroadcastMb", "128")
        armed += "runtimeBroadcastMb=128"
      }
    }

    val hasBhj = nodes.exists(n => n.isInstanceOf[BroadcastHashJoinExec] || n.nodeName.contains("BroadcastHashJoin"))
    if (hasBhj && conf.get("spark.flashpoint.runtimeFilter", "false") != "true") {
      conf.set("spark.flashpoint.runtimeFilter", "true")
      armed += "runtimeFilter"
    }

    val cachedCount = warmBroadcastStageCache(spark, nodes)
    if (cachedCount > 0 && conf.get("spark.flashpoint.reuseBroadcast", "false") != "true") {
      conf.set("spark.flashpoint.reuseBroadcast", "true")
      armed += s"reuseBroadcast(cached=$cachedCount)"
    }

    if (PlanGuards.isCometSession(spark) && hasSmj && sortMs >= 500L && conf.get("spark.sql.join.preferSortMergeJoin", "true") != "false") {
      conf.set("spark.sql.join.preferSortMergeJoin", "false")
      armed += "preferHashJoinForComet"
    }

    val smallOverPartitioned = nodes.exists {
      case sh: ShuffleExchangeLike =>
        sh.outputPartitioning.numPartitions >= 64 &&
        metricVal(sh, "shuffleBytesWritten", "dataSize") > 0L &&
        metricVal(sh, "shuffleBytesWritten", "dataSize") < 16L * 1024L * 1024L &&
        metricVal(sh, "shuffleRecordsWritten") < 500000L
      case _ => false
    }
    if (smallOverPartitioned && FlashpointConf.intVal(spark, "spark.flashpoint.tightShufflePartitions") <= 0) {
      conf.set("spark.flashpoint.tightShufflePartitions", "16")
      armed += "tightShufflePartitions=16"
    }
    armed.toSeq
  }

  private class TelemetryListener(spark: SparkSession) extends QueryExecutionListener {
    override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
      val nodes = flattenPlan(qe.executedPlan)
      val sortMs = nodes.collect {
        case s: SortExec                           => metricVal(s, "sortTime")
        case n if n.nodeName.contains("CometSort") => metricVal(n, "sortTime", "totalTime")
      }.sum
      val aggMs = nodes.collect {
        case a: HashAggregateExec                           => metricVal(a, "aggTime")
        case n if n.nodeName.contains("CometHashAggregate") => metricVal(n, "aggTime", "totalTime")
      }.sum
      val shuffleBytes = nodes.collect {
        case sh: ShuffleExchangeLike => metricVal(sh, "shuffleBytesWritten", "dataSize")
      }.sum
      val spillBytes = nodes.map(n => metricVal(n, "spillSize", "spill_size")).sum
      val planText = qe.executedPlan.toString
      val hasBnlj = hasRangeJoin(nodes, planText)
      val autoEnabled = FlashpointConf.bool(spark, "spark.flashpoint.autoTelemetry")

      val armed =
        if (autoEnabled) applyAutoTuning(spark, nodes, planText, sortMs, shuffleBytes)
        else Nil

      val round1 = (v: Double) => math.round(v * 10.0) / 10.0
      val round2 = (v: Double) => math.round(v * 100.0) / 100.0
      val snap = TelemetrySnapshot(
        wallMs = round1(durationNs / 1e6),
        sortMs = sortMs,
        aggMs = aggMs,
        shuffleWrittenMb = round2(shuffleBytes / 1048576.0),
        spillMb = round2(spillBytes / 1048576.0),
        bottleneck = pickBottleneck(hasBnlj, sortMs, aggMs, shuffleBytes),
        armed = armed
      )
      lastSnapshotRef.set(snap)
      Try(spark.conf.set("spark.flashpoint.lastTelemetryJson", snap.toJson))
      if (autoEnabled || armed.nonEmpty) {
        println(s"[FP-TELEMETRY] ${snap.toJson}")
      }
    }

    override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = ()
  }
}
