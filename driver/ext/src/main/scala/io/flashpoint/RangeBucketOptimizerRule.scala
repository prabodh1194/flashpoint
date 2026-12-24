package io.flashpoint

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Attribute, AttributeReference, AttributeSet, Cast, Coalesce, Divide, EqualTo, Explode, Expression, GreaterThan, GreaterThanOrEqual, If, IntegralDivide, IsNull, LessThan, LessThanOrEqual, Literal, NamedExpression, PredicateHelper, Sequence, TimeAdd}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Complete, Count, Max, Min, Sum}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, BROADCAST, Generate, Join, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.types.{DayTimeIntervalType, DecimalType, DoubleType, LongType, TimestampNTZType, TimestampType}
import scala.collection.mutable.ArrayBuffer

/** Shared bounded temporal range-predicate matcher for RangeBucketOptimizerRule & EagerRangeAggRule. */
object RangeJoinMatcher extends PredicateHelper {
  private val minBucketSeconds = 60L
  private val maxWindowMicros = 6L * 3600L * 1000000L
  private val microUnit = 1L
  private val microsPerSec = 1000000L

  def unwrapCast(expr: Expression): Expression = expr match {
    case Cast(child, _: TimestampType | _: TimestampNTZType, _, _) => child
    case other => other
  }

  private def extractOffset(boundExpr: Expression): Option[(Expression, Long)] = unwrapCast(boundExpr) match {
    case TimeAdd(base, Literal(micros: Long, _: DayTimeIntervalType), _) => Some((base, micros))
    case _ => None
  }

  private def isTimestampExpr(expr: Expression): Boolean =
    expr.dataType == TimestampType || expr.dataType == TimestampNTZType

  case class RangeDetail(
      streamTs: Expression,
      lowExpr: Expression,
      highExpr: Expression,
      loInc: Boolean,
      hiInc: Boolean,
      bucketSecs: Long
  )

  def findRangeDetail(
      preds: Seq[Expression],
      streamPlan: LogicalPlan,
      buildPlan: LogicalPlan
  ): Option[RangeDetail] = {
    val lowers = preds.collect {
      case GreaterThanOrEqual(l, r) if isTimestampExpr(l) && l.references.subsetOf(streamPlan.outputSet) && r.references.subsetOf(buildPlan.outputSet) => (l, r, true)
      case GreaterThan(l, r)        if isTimestampExpr(l) && l.references.subsetOf(streamPlan.outputSet) && r.references.subsetOf(buildPlan.outputSet) => (l, r, false)
    }
    val uppers = preds.collect {
      case LessThanOrEqual(l, r) if isTimestampExpr(l) && l.references.subsetOf(streamPlan.outputSet) && r.references.subsetOf(buildPlan.outputSet) => (l, r, true)
      case LessThan(l, r)        if isTimestampExpr(l) && l.references.subsetOf(streamPlan.outputSet) && r.references.subsetOf(buildPlan.outputSet) => (l, r, false)
    }
    val matches = for {
      (l1, rLow, loInc) <- lowers
      (l2, rHigh, hiInc) <- uppers if l1.semanticEquals(l2)
      (base1, off1) <- extractOffset(rLow)
      (base2, off2) <- extractOffset(rHigh)
      if base1.semanticEquals(base2) && (off2 - off1) > microUnit && (off2 - off1) <= maxWindowMicros
    } yield RangeDetail(l1, rLow, rHigh, loInc, hiInc, math.max(minBucketSeconds, (off2 - off1) / microsPerSec))
    matches.headOption
  }

  def findRangePair(
      preds: Seq[Expression],
      streamPlan: LogicalPlan,
      buildPlan: LogicalPlan
  ): Option[(Expression, Expression, Expression, Long)] =
    findRangeDetail(preds, streamPlan, buildPlan).map(d => (d.streamTs, d.lowExpr, d.highExpr, d.bucketSecs))
}

/** Yan & Larson (VLDB'95) Eager Partial Aggregation + FlashAttention IO-Aware Window-Broadcast
 *  Duality (`RangePrefixJoin`) pushed below bounded temporal range joins.
 *
 *  Admission & Fallback:
 *  - When `spark.flashpoint.rangePrefixMode` != `"driver_collect"` (default `"auto"`) and all
 *    metrics are monoidal (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`), emits `RangePrefixJoin(..., shardLocal = true)`
 *    over a zero-shuffle `Project` of `streamPlan` so workers stream L2-resident 16K-row tiles
 *    against broadcast windows (`<= 250K`), eliminating the 100M-row pre-agg shuffle and 2M-ts driver cap.
 *  - Falls back to driver-collected pre-aggregated `RangePrefixJoin(..., shardLocal = false)` or
 *    `RangeBucketOptimizerRule` whenever window count or predicate shape violates preconditions.
 *
 *  References:
 *  - Weipeng Yan, Per-Åke Larson, "Eager Aggregation and Lazy Aggregation", VLDB 1995.
 *  - Tri Dao et al., "FlashAttention", NeurIPS 2022 (arXiv:2205.14135); Dao, ICLR 2024 (arXiv:2307.08691).
 *  - Daichi Amagata, Panagiotis Bouros, Nikos Mamoulis, "FIRAS", PACMMOD / SIGMOD 2026.
 */
case class EagerRangeAggRule(spark: SparkSession) extends Rule[LogicalPlan] with PredicateHelper {
  private val MarkerPrefix = "_fp_eager_"

  private def unwrapProject(plan: LogicalPlan): Option[(Join, Map[org.apache.spark.sql.catalyst.expressions.ExprId, Expression])] =
    plan match {
      case j: Join => Some((j, Map.empty))
      case Project(plist, j: Join) =>
        val m = plist.collect { case a: Alias => a.exprId -> a.child }.toMap
        Some((j, m))
      case _ => None
    }

  private def inlineMap(expr: Expression, m: Map[org.apache.spark.sql.catalyst.expressions.ExprId, Expression]): Expression =
    if (m.isEmpty) expr else expr.transformUp { case a: Attribute => m.getOrElse(a.exprId, a) }

  private def tryRewriteAggregate(agg: Aggregate): Option[LogicalPlan] = {
    val (j, projMap) = unwrapProject(agg.child).getOrElse(return None)
    if (j.joinType != Inner || j.condition.isEmpty) return None
    val cond = j.condition.get
    if (j.left.output.exists(_.name.startsWith(MarkerPrefix)) || j.right.output.exists(_.name.startsWith(MarkerPrefix))) {
      return None
    }
    val buildThreshold = FlashpointConf.longVal(spark, "spark.sql.autoBroadcastJoinThreshold", 10485760L)
    val rightIsSmall = j.hint.rightHint.exists(_.strategy.contains(BROADCAST)) || j.right.stats.sizeInBytes <= buildThreshold
    val leftIsSmall = j.hint.leftHint.exists(_.strategy.contains(BROADCAST)) || j.left.stats.sizeInBytes <= buildThreshold
    val preds = splitConjunctivePredicates(cond)

    val (streamPlan, buildPlan, streamTs, detail, isRightBuild) = if (rightIsSmall) {
      RangeJoinMatcher.findRangeDetail(preds, j.left, j.right) match {
        case Some(d) => RangeJoinMatcher.unwrapCast(d.streamTs) match {
          case a: Attribute => (j.left, j.right, a, d, true)
          case _            => return None
        }
        case None => return None
      }
    } else if (leftIsSmall) {
      RangeJoinMatcher.findRangeDetail(preds, j.right, j.left) match {
        case Some(d) => RangeJoinMatcher.unwrapCast(d.streamTs) match {
          case a: Attribute => (j.right, j.left, a, d, false)
          case _            => return None
        }
        case None => return None
      }
    } else {
      return None
    }

    // Join condition must reference only streamTs from streamPlan.
    val streamCondRefs = cond.references.intersect(streamPlan.outputSet)
    if (!streamCondRefs.subsetOf(AttributeSet(streamTs))) return None

    val inlinedGroups = agg.groupingExpressions.map(inlineMap(_, projMap))
    if (!inlinedGroups.forall(_.references.subsetOf(buildPlan.outputSet))) return None

    val inlinedAggs = agg.aggregateExpressions.map(ne => inlineMap(ne, projMap).asInstanceOf[NamedExpression])
    val preAggExprs = ArrayBuffer[NamedExpression](streamTs)
    val rawRowExprs = ArrayBuffer[NamedExpression]()
    var sawAgg = false
    var idx = 0

    def nextName(tag: String): String = {
      idx += 1
      s"${MarkerPrefix}${tag}_$idx"
    }

    var failed = false
    def rewriteExpr(expr: Expression): Expression = expr match {
      case ae @ AggregateExpression(func, _, isDistinct, filter, _) =>
        if (isDistinct || filter.isDefined) {
          failed = true
          ae
        } else {
          sawAgg = true
          func match {
            case Count(Seq(Literal(v, _))) if v != null =>
              val pre = Alias(AggregateExpression(Count(Seq(Literal(1))), Complete, isDistinct = false), nextName("cnt"))()
              preAggExprs += pre
              rawRowExprs += Alias(Literal(1L), pre.name)(exprId = pre.exprId)
              Coalesce(Seq(AggregateExpression(Sum(pre.toAttribute), Complete, isDistinct = false), Literal(0L)))
            case Count(Seq(e)) if e.references.subsetOf(streamPlan.outputSet) =>
              val pre = Alias(AggregateExpression(Count(Seq(e)), Complete, isDistinct = false), nextName("cnt"))()
              preAggExprs += pre
              rawRowExprs += Alias(If(IsNull(e), Literal(0L), Literal(1L)), pre.name)(exprId = pre.exprId)
              Coalesce(Seq(AggregateExpression(Sum(pre.toAttribute), Complete, isDistinct = false), Literal(0L)))
            case Sum(e, _) if e.references.subsetOf(streamPlan.outputSet) && !e.dataType.isInstanceOf[DecimalType] =>
              val pre = Alias(AggregateExpression(Sum(e), Complete, isDistinct = false), nextName("sum"))()
              preAggExprs += pre
              rawRowExprs += Alias(Cast(e, pre.dataType), pre.name)(exprId = pre.exprId)
              AggregateExpression(Sum(pre.toAttribute), Complete, isDistinct = false)
            case Average(e, _) if e.references.subsetOf(streamPlan.outputSet) && !e.dataType.isInstanceOf[DecimalType] =>
              val preSum = Alias(AggregateExpression(Sum(Cast(e, DoubleType)), Complete, isDistinct = false), nextName("asum"))()
              val preCnt = Alias(AggregateExpression(Count(Seq(e)), Complete, isDistinct = false), nextName("acnt"))()
              preAggExprs += preSum
              preAggExprs += preCnt
              rawRowExprs += Alias(Cast(e, DoubleType), preSum.name)(exprId = preSum.exprId)
              rawRowExprs += Alias(If(IsNull(e), Literal(0L), Literal(1L)), preCnt.name)(exprId = preCnt.exprId)
              val outerSum = AggregateExpression(Sum(preSum.toAttribute), Complete, isDistinct = false)
              val outerCnt = AggregateExpression(Sum(preCnt.toAttribute), Complete, isDistinct = false)
              If(EqualTo(outerCnt, Literal(0L)), Literal(null, DoubleType), Divide(outerSum, Cast(outerCnt, DoubleType)))
            case Min(e) if e.references.subsetOf(streamPlan.outputSet) =>
              val pre = Alias(AggregateExpression(Min(e), Complete, isDistinct = false), nextName("min"))()
              preAggExprs += pre
              rawRowExprs += Alias(e, pre.name)(exprId = pre.exprId)
              AggregateExpression(Min(pre.toAttribute), Complete, isDistinct = false)
            case Max(e) if e.references.subsetOf(streamPlan.outputSet) =>
              val pre = Alias(AggregateExpression(Max(e), Complete, isDistinct = false), nextName("max"))()
              preAggExprs += pre
              rawRowExprs += Alias(e, pre.name)(exprId = pre.exprId)
              AggregateExpression(Max(pre.toAttribute), Complete, isDistinct = false)
            case _ =>
              failed = true
              ae
          }
        }
      case other =>
        other.mapChildren(rewriteExpr)
    }

    val rewrittenAggs = inlinedAggs.map(ne => rewriteExpr(ne).asInstanceOf[NamedExpression])
    if (failed || !sawAgg) return None

    val usePrefix = spark.conf.get("spark.flashpoint.rangePrefixAgg", "true").equalsIgnoreCase("true")
    val prefixKindsOpt: Option[Seq[Byte]] = if (
      usePrefix &&
      preds.length == 2 &&
      detail.lowExpr.dataType == detail.streamTs.dataType &&
      detail.highExpr.dataType == detail.streamTs.dataType
    ) {
      val mapped = preAggExprs.drop(1).map { ne =>
        (ne.name, ne.dataType) match {
          case (n, LongType) if n.startsWith(s"${MarkerPrefix}cnt_") || n.startsWith(s"${MarkerPrefix}acnt_") || n.startsWith(s"${MarkerPrefix}sum_") => Some(RangePrefixKinds.SumI64)
          case (n, DoubleType) if n.startsWith(s"${MarkerPrefix}sum_") || n.startsWith(s"${MarkerPrefix}asum_") => Some(RangePrefixKinds.SumF64)
          case (n, LongType | org.apache.spark.sql.types.IntegerType) if n.startsWith(s"${MarkerPrefix}min_") => Some(RangePrefixKinds.MinI64)
          case (n, LongType | org.apache.spark.sql.types.IntegerType) if n.startsWith(s"${MarkerPrefix}max_") => Some(RangePrefixKinds.MaxI64)
          case (n, DoubleType) if n.startsWith(s"${MarkerPrefix}min_") => Some(RangePrefixKinds.MinF64)
          case (n, DoubleType) if n.startsWith(s"${MarkerPrefix}max_") => Some(RangePrefixKinds.MaxF64)
          case _ => None
        }
      }
      if (mapped.forall(_.isDefined)) Some(mapped.map(_.get).toSeq) else None
    } else {
      None
    }
    val newJoin: LogicalPlan = prefixKindsOpt match {
      case Some(kinds) =>
        val (tsGrpExpr, tsOutExpr) = detail.streamTs match {
          case a: Attribute => (a, a)
          case other        => (other, Alias(other, s"${MarkerPrefix}ts")())
        }
        val mode = spark.conf.get("spark.flashpoint.rangePrefixMode", "auto").trim.toLowerCase
        val useWinBc = mode != "driver_collect"
        if (useWinBc) {
          val rawProj = Project(tsOutExpr +: rawRowExprs.toSeq, streamPlan)
          RangePrefixJoin(rawProj, buildPlan, tsOutExpr.toAttribute, detail.lowExpr, detail.highExpr, detail.loInc, detail.hiInc, kinds, shardLocal = true)
        } else {
          val prefixPreAgg = Aggregate(Seq(tsGrpExpr), tsOutExpr +: preAggExprs.drop(1).toSeq, streamPlan)
          RangePrefixJoin(prefixPreAgg, buildPlan, tsOutExpr.toAttribute, detail.lowExpr, detail.highExpr, detail.loInc, detail.hiInc, kinds, shardLocal = false)
        }
      case None =>
        val preAgg = Aggregate(Seq(streamTs), preAggExprs.toSeq, streamPlan)
        if (isRightBuild) Join(preAgg, buildPlan, Inner, Some(cond), j.hint)
        else Join(buildPlan, preAgg, Inner, Some(cond), j.hint)
    }
    val newAgg = Aggregate(inlinedGroups, rewrittenAggs, newJoin)
    if (newAgg.resolved && rewrittenAggs.forall(_.references.subsetOf(newJoin.outputSet))) Some(newAgg) else None
  }

  override def apply(plan: LogicalPlan): LogicalPlan = {
    FlashpointTelemetryHook.ensureAttached(spark)
    if (!FlashpointConf.bool(spark, "spark.flashpoint.rangeEquiJoin")) return plan
    if (!spark.conf.get("spark.flashpoint.eagerRangeAgg", "true").equalsIgnoreCase("true")) return plan
    plan.transformUp {
      case agg: Aggregate => tryRewriteAggregate(agg).getOrElse(agg)
    }
  }
}

/** Rewrites bounded temporal range joins (ts >= center - d1 AND ts < center + d2) into
 *  bucketed equi-joins by expanding small build rows across their adaptive [bLow, bHigh] bins.
 */
case class RangeBucketOptimizerRule(spark: SparkSession) extends Rule[LogicalPlan] with PredicateHelper {
  private def toUnixSec(expr: Expression): Expression = expr.dataType match {
    case TimestampType    => Cast(expr, LongType, Some("UTC"))
    case TimestampNTZType => Cast(Cast(expr, TimestampType, Some("UTC")), LongType, Some("UTC"))
    case _                => Cast(Cast(expr, TimestampType, Some("UTC")), LongType, Some("UTC"))
  }

  private def bucketExpr(expr: Expression, bucketSecs: Long): Expression =
    IntegralDivide(toUnixSec(expr), Literal(bucketSecs))

  private def rewriteJoinSides(
      streamPlan: LogicalPlan,
      buildPlan: LogicalPlan,
      streamTs: Expression,
      buildLow: Expression,
      buildHigh: Expression,
      bucketSecs: Long,
      cond: Expression
  ): (LogicalPlan, LogicalPlan, Expression) = {
    val sBktAlias = Alias(bucketExpr(streamTs, bucketSecs), "_fp_bkt_l")()
    val sBktRef = sBktAlias.toAttribute
    val streamWithBkt = Project(streamPlan.output :+ sBktAlias, streamPlan)

    val bSeq = Sequence(bucketExpr(buildLow, bucketSecs), bucketExpr(buildHigh, bucketSecs), Some(Literal(1L)), Some("UTC"))
    val bOut = AttributeReference("_fp_bkt_r", LongType, nullable = false)()
    val buildWithBkt = Generate(Explode(bSeq), unrequiredChildIndex = Nil, outer = false, qualifier = None, generatorOutput = Seq(bOut), child = buildPlan)

    val newCond = And(EqualTo(sBktRef, bOut), cond)
    if (streamWithBkt.resolved && buildWithBkt.resolved && newCond.resolved) {
      (streamWithBkt, buildWithBkt, newCond)
    } else {
      throw new IllegalStateException(
        s"unresolved: s=${streamWithBkt.resolved} b=${buildWithBkt.resolved} c=${newCond.resolved}"
      )
    }
  }

  override def apply(plan: LogicalPlan): LogicalPlan = {
    FlashpointTelemetryHook.ensureAttached(spark)
    if (!FlashpointConf.bool(spark, "spark.flashpoint.rangeEquiJoin")) return plan
    plan.transformUp {
      case j @ Join(left, right, Inner, Some(cond), hint)
          if !left.output.exists(_.name == "_fp_bkt_l") && !right.output.exists(_.name == "_fp_bkt_r") =>
        val preds = splitConjunctivePredicates(cond)
        val buildThreshold = FlashpointConf.longVal(spark, "spark.sql.autoBroadcastJoinThreshold", 10485760L)
        val rightIsSmall = hint.rightHint.exists(_.strategy.contains(BROADCAST)) || right.stats.sizeInBytes <= buildThreshold
        val leftIsSmall  = hint.leftHint.exists(_.strategy.contains(BROADCAST)) || left.stats.sizeInBytes <= buildThreshold

        if (rightIsSmall) {
          RangeJoinMatcher.findRangePair(preds, left, right) match {
            case Some((sTs, bLow, bHigh, bktSecs)) =>
              val (nl, nr, nc) = rewriteJoinSides(left, right, sTs, bLow, bHigh, bktSecs, cond)
              Join(nl, nr, Inner, Some(nc), hint)
            case None => j
          }
        } else if (leftIsSmall) {
          RangeJoinMatcher.findRangePair(preds, right, left) match {
            case Some((sTs, bLow, bHigh, bktSecs)) =>
              val (nr, nl, nc) = rewriteJoinSides(right, left, sTs, bLow, bHigh, bktSecs, cond)
              Join(nl, nr, Inner, Some(nc), hint)
            case None => j
          }
        } else {
          j
        }
    }
  }
}
