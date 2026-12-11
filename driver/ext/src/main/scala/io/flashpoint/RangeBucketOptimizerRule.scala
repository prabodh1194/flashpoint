package io.flashpoint

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Alias, And, AttributeReference, Cast, EqualTo, Explode, Expression, GreaterThan, GreaterThanOrEqual, IntegralDivide, LessThan, LessThanOrEqual, Literal, PredicateHelper, Sequence, TimeAdd}
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{BROADCAST, Generate, Join, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.types.{DayTimeIntervalType, LongType, TimestampNTZType, TimestampType}

/** Rewrites bounded temporal range joins (ts >= center - d1 AND ts < center + d2) into
 *  bucketed equi-joins by expanding small build rows across their [bLow, bHigh] 1-hour bins.
 */
case class RangeBucketOptimizerRule(spark: SparkSession) extends Rule[LogicalPlan] with PredicateHelper {
  private val minBucketSeconds = 60L
  private val maxWindowMicros = 6L * 3600L * 1000000L
  private val microUnit = 1L
  private val microsPerSec = 1000000L

  private def unwrapCast(expr: Expression): Expression = expr match {
    case Cast(child, _: TimestampType | _: TimestampNTZType, _, _) => child
    case other => other
  }

  private def extractOffset(boundExpr: Expression): Option[(Expression, Long)] = unwrapCast(boundExpr) match {
    case TimeAdd(base, Literal(micros: Long, _: DayTimeIntervalType), _) => Some((base, micros))
    case _ => None
  }

  private def isTimestampExpr(expr: Expression): Boolean =
    expr.dataType == TimestampType || expr.dataType == TimestampNTZType

  private def toUnixSec(expr: Expression): Expression = expr.dataType match {
    case TimestampType    => Cast(expr, LongType, Some("UTC"))
    case TimestampNTZType => Cast(Cast(expr, TimestampType, Some("UTC")), LongType, Some("UTC"))
    case _                => Cast(Cast(expr, TimestampType, Some("UTC")), LongType, Some("UTC"))
  }

  private def bucketExpr(expr: Expression, bucketSecs: Long): Expression =
    IntegralDivide(toUnixSec(expr), Literal(bucketSecs))

  private def findRangePair(
      preds: Seq[Expression],
      streamPlan: LogicalPlan,
      buildPlan: LogicalPlan
  ): Option[(Expression, Expression, Expression, Long)] = {
    val lowers = preds.collect {
      case GreaterThanOrEqual(l, r) if isTimestampExpr(l) && l.references.subsetOf(streamPlan.outputSet) && r.references.subsetOf(buildPlan.outputSet) => (l, r)
      case GreaterThan(l, r)        if isTimestampExpr(l) && l.references.subsetOf(streamPlan.outputSet) && r.references.subsetOf(buildPlan.outputSet) => (l, r)
    }
    val uppers = preds.collect {
      case LessThanOrEqual(l, r) if isTimestampExpr(l) && l.references.subsetOf(streamPlan.outputSet) && r.references.subsetOf(buildPlan.outputSet) => (l, r)
      case LessThan(l, r)        if isTimestampExpr(l) && l.references.subsetOf(streamPlan.outputSet) && r.references.subsetOf(buildPlan.outputSet) => (l, r)
    }
    val matches = for {
      (l1, rLow) <- lowers
      (l2, rHigh) <- uppers if l1.semanticEquals(l2)
      (base1, off1) <- extractOffset(rLow)
      (base2, off2) <- extractOffset(rHigh)
      if base1.semanticEquals(base2) && (off2 - off1) > microUnit && (off2 - off1) <= maxWindowMicros
    } yield (l1, rLow, rHigh, math.max(minBucketSeconds, (off2 - off1) / microsPerSec))
    matches.headOption
  }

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
          findRangePair(preds, left, right) match {
            case Some((sTs, bLow, bHigh, bktSecs)) =>
              val (nl, nr, nc) = rewriteJoinSides(left, right, sTs, bLow, bHigh, bktSecs, cond)
              Join(nl, nr, Inner, Some(nc), hint)
            case None => j
          }
        } else if (leftIsSmall) {
          findRangePair(preds, right, left) match {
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
