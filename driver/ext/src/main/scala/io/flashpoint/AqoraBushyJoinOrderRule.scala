package io.flashpoint

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight}
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter, RightOuter}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{InputAdapter, SortExec, SparkPlan, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.{AQEShuffleReadExec, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.joins.{ShuffledHashJoinExec, SortMergeJoinExec}

/** AQORA-style mid-flight AQE QueryStageOptimizerRule (#82).
 *  Unwraps SortExec/AQEShuffleReadExec around materialized ShuffleQueryStageExecs,
 *  inspects actual runtime post-filter byte counts, strips redundant SortExecs,
 *  and converts SortMergeJoinExec into ShuffledHashJoinExec on the smaller materialized side.
 */
case class AqoraBushyJoinOrderRule(spark: SparkSession) extends Rule[SparkPlan] {

  private def unwrapStage(plan: SparkPlan): Option[ShuffleQueryStageExec] = plan match {
    case s: ShuffleQueryStageExec           => Some(s)
    case AQEShuffleReadExec(child, _)       => unwrapStage(child)
    case SortExec(_, _, child, _)           => unwrapStage(child)
    case WholeStageCodegenExec(child)       => unwrapStage(child)
    case InputAdapter(child)                => unwrapStage(child)
    case _                                  => None
  }

  private def stripSort(plan: SparkPlan): SparkPlan = plan match {
    case SortExec(_, _, child, _)     => child
    case WholeStageCodegenExec(child) => stripSort(child)
    case InputAdapter(child)          => stripSort(child)
    case other                        => other
  }

  private def stageBytes(plan: SparkPlan): Option[Long] =
    unwrapStage(plan).filter(_.isMaterialized).flatMap(_.mapStats).map(_.bytesByPartitionId.sum)

  override def apply(plan: SparkPlan): SparkPlan = {
    val maxHashMb = FlashpointConf.intVal(spark, "spark.flashpoint.aqoraHashMb")
    if (maxHashMb <= 0) return plan
    val maxHashBytes = maxHashMb.toLong * 1024L * 1024L
    plan.transformUp {
      case smj @ SortMergeJoinExec(lKeys, rKeys, joinType, cond, left, right, _)
          if joinType == Inner || joinType == LeftOuter || joinType == RightOuter =>
        (stageBytes(left), stageBytes(right)) match {
          case (Some(lBytes), Some(rBytes)) =>
            val pickLeft = lBytes <= rBytes && lBytes <= maxHashBytes && joinType != LeftOuter
            val pickRight = rBytes < lBytes && rBytes <= maxHashBytes && joinType != RightOuter
            if (pickLeft) {
              println(s"[FP-AQORA] SMJ -> ShuffledHashJoin(BuildLeft) left=${lBytes}B right=${rBytes}B")
              ShuffledHashJoinExec(lKeys, rKeys, joinType, BuildLeft, cond, stripSort(left), stripSort(right))
            } else if (pickRight) {
              println(s"[FP-AQORA] SMJ -> ShuffledHashJoin(BuildRight) left=${lBytes}B right=${rBytes}B")
              ShuffledHashJoinExec(lKeys, rKeys, joinType, BuildRight, cond, stripSort(left), stripSort(right))
            } else smj
          case _ => smj
        }
      case shj @ ShuffledHashJoinExec(_, _, Inner, BuildLeft, _, left, right, _) =>
        (stageBytes(left), stageBytes(right)) match {
          case (Some(lBytes), Some(rBytes)) if rBytes < lBytes =>
            println(s"[FP-AQORA] flipped SHJ BuildLeft -> BuildRight left=${lBytes}B right=${rBytes}B")
            shj.copy(buildSide = BuildRight)
          case _ => shj
        }
      case shj @ ShuffledHashJoinExec(_, _, Inner, BuildRight, _, left, right, _) =>
        (stageBytes(left), stageBytes(right)) match {
          case (Some(lBytes), Some(rBytes)) if lBytes < rBytes =>
            println(s"[FP-AQORA] flipped SHJ BuildRight -> BuildLeft left=${lBytes}B right=${rBytes}B")
            shj.copy(buildSide = BuildLeft)
          case _ => shj
        }
    }
  }
}
