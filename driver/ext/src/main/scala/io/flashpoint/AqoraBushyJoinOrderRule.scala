package io.flashpoint

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeSet, BindReferences, Expression, NamedExpression}
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, BuildSide}
import org.apache.spark.sql.catalyst.plans.{Inner, JoinType, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.{BROADCAST, HintInfo, Join, JoinHint, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{InputAdapter, ProjectExec, SortExec, SparkPlan, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.{AQEShuffleReadExec, BroadcastQueryStageExec, LogicalQueryStage, QueryStageExec, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.exchange.{BroadcastExchangeExec, ShuffleExchangeExec}
import org.apache.spark.sql.execution.joins.{BroadcastHashJoinExec, HashJoin, HashedRelationBroadcastMode, ShuffledHashJoinExec, SortMergeJoinExec}

/** AQORA-style mid-flight LogicalQueryStage bushy & star join re-ordering rule (#82).
 *  Runs inside Spark AQE reOptimize() once leaf LogicalQueryStages have materialized
 *  their actual post-filter runtime byte counts. Rotates selective small tables below
 *  large joins:
 *    - Star rotation:  ((A ⋈ B_big) ⋈ C_small) -> ((A ⋈ C_small) ⋈ B_big)
 *    - Bushy rotation: ((A_big ⋈ B) ⋈ C_small) -> (A_big ⋈ (B ⋈ C_small))
 */
case class AqoraLogicalBushyRule(spark: SparkSession) extends Rule[LogicalPlan] {

  private def runtimeBytes(lp: LogicalPlan): Option[Long] = lp match {
    case lqs: LogicalQueryStage =>
      lqs.physicalPlan match {
        case s: ShuffleQueryStageExec if s.isMaterialized =>
          s.mapStats.map(_.bytesByPartitionId.sum)
        case b: BroadcastQueryStageExec if b.isMaterialized =>
          Some(b.getRuntimeStatistics.sizeInBytes.toLong)
        case _ => None
      }
    case Project(_, child) => runtimeBytes(child)
    case _                 => None
  }

  private def unwrapLogicalInner(lp: LogicalPlan): Option[(Join, Seq[NamedExpression])] = lp match {
    case j @ Join(_, _, Inner, Some(_), _) => Some((j, Nil))
    case Project(proj, j @ Join(_, _, Inner, Some(_), _))
        if proj.forall(_.isInstanceOf[Attribute]) =>
      Some((j, proj))
    case _ => None
  }

  override def apply(plan: LogicalPlan): LogicalPlan = {
    val maxHashMb = FlashpointConf.intVal(spark, "spark.flashpoint.aqoraHashMb")
    val maxBcMb = FlashpointConf.intVal(spark, "spark.flashpoint.aqoraBroadcastMb")
    val bushyOn = FlashpointConf.bool(spark, "spark.flashpoint.aqoraBushy", default = maxHashMb > 0 || maxBcMb > 0)
    if (!bushyOn) return plan
    val maxBcBytes = (if (maxBcMb > 0) maxBcMb.toLong else 192L) * 1024L * 1024L
    val bcRightHint = JoinHint(None, Some(HintInfo(Some(BROADCAST))))

    plan.transformUp {
      case outer @ Join(left, right, Inner, Some(outerCond), outerHint) =>
        (unwrapLogicalInner(left), runtimeBytes(right)) match {
          case (Some((Join(a, b, Inner, Some(innerCond), innerHint), innerProj)), Some(cBytes)) =>
            val probeRefs = outerCond.references -- right.outputSet
            val rotHint = if (cBytes <= maxBcBytes) bcRightHint else outerHint
            if (probeRefs.nonEmpty && probeRefs.subsetOf(a.outputSet)) {
              runtimeBytes(b) match {
                case Some(bBytes) if cBytes * 2L < bBytes =>
                  println(s"[FP-AQORA-LOGICAL-STAR] rotated C(${cBytes}B) below B(${bBytes}B) bc=${cBytes <= maxBcBytes}")
                  val newInner = Join(a, right, Inner, Some(outerCond), rotHint)
                  val newOuter = Join(newInner, b, Inner, Some(innerCond), innerHint)
                  Project(outer.output, newOuter)
                case _ => outer
              }
            } else if (probeRefs.nonEmpty && probeRefs.subsetOf(b.outputSet)) {
              runtimeBytes(a) match {
                case Some(aBytes) if cBytes * 2L < aBytes =>
                  println(s"[FP-AQORA-LOGICAL-BUSHY] rotated C(${cBytes}B) into B below A(${aBytes}B) bc=${cBytes <= maxBcBytes}")
                  val bushyRight = Join(b, right, Inner, Some(outerCond), rotHint)
                  val newOuter = Join(a, bushyRight, Inner, Some(innerCond), innerHint)
                  Project(outer.output, newOuter)
                case _ => outer
              }
            } else outer
          case _ => outer
        }
    }
  }
}

/** AQORA-style mid-flight AQE QueryStageOptimizerRule (#82).
 *
 *  Performs three runtime-stats-driven transformations between completed AQE stages:
 *  1) Mid-flight 3+ table Star & Bushy Join Rotation: inspects materialized stage bytes
 *     on ((A ⋈ B) ⋈ C). When C is small (<= aqoraBroadcastMb) and significantly smaller
 *     than the skipped sibling, pushes C down as a BroadcastHashJoin directly onto A
 *     (star rotation: (A ⋈ C) ⋈ B) or onto B (bushy rotation: A ⋈ (B ⋈ C)) below SortExec,
 *     preserving partitioning/ordering and wrapping with ProjectExec for exact output schema.
 *  2) Runtime SMJ -> BroadcastHashJoin promotion when projected materialized build stage
 *     fits within aqoraBroadcastMb (eliminates full fact-table sort & shuffle).
 *  3) Runtime SMJ -> ShuffledHashJoin promotion (stripping both SortExecs) and SHJ build-side
 *     flipping based on actual post-filter materialized bytes.
 */
case class AqoraBushyJoinOrderRule(spark: SparkSession) extends Rule[SparkPlan] {

  private def unwrapQueryStage(plan: SparkPlan): Option[QueryStageExec] = plan match {
    case q: QueryStageExec            => Some(q)
    case AQEShuffleReadExec(child, _) => unwrapQueryStage(child)
    case SortExec(_, _, child, _)     => unwrapQueryStage(child)
    case WholeStageCodegenExec(child) => unwrapQueryStage(child)
    case InputAdapter(child)          => unwrapQueryStage(child)
    case _                            => None
  }

  private def stripSort(plan: SparkPlan): SparkPlan = plan match {
    case SortExec(_, _, child, _)     => stripSort(child)
    case WholeStageCodegenExec(child) => stripSort(child)
    case InputAdapter(child)          => stripSort(child)
    case other                        => other
  }

  private def stageBytes(plan: SparkPlan): Option[Long] = unwrapQueryStage(plan) match {
    case Some(s: ShuffleQueryStageExec) if s.isMaterialized =>
      s.mapStats.map(_.bytesByPartitionId.sum)
    case Some(b: BroadcastQueryStageExec) if b.isMaterialized =>
      Some(b.getRuntimeStatistics.sizeInBytes.toLong)
    case _ => None
  }

  private def hasSkewedPartitions(plan: SparkPlan): Boolean = unwrapQueryStage(plan) match {
    case Some(s: ShuffleQueryStageExec) if s.isMaterialized =>
      s.mapStats.exists { st =>
        val sizes = st.bytesByPartitionId.filter(_ > 0L).sorted
        if (sizes.length < 4) false
        else {
          val median = sizes(sizes.length / 2)
          val maxSz = sizes.last
          maxSz >= 4L * 1024L * 1024L && maxSz >= median * 3L
        }
      }
    case _ => false
  }

  private def makeBroadcastBuild(plan: SparkPlan, buildKeys: Seq[Expression]): SparkPlan = plan match {
    case bq: BroadcastQueryStageExec => bq
    case _ =>
      val raw = stripSort(plan)
      val rewrittenKeys = HashJoin.rewriteKeyExpr(buildKeys)
      val mode = HashedRelationBroadcastMode(
        BindReferences.bindReferences(rewrittenKeys, raw.output),
        isNullAware = false
      )
      BroadcastExchangeExec(mode, raw)
  }

  private def injectBelowSort(branch: SparkPlan, transform: SparkPlan => SparkPlan): SparkPlan = branch match {
    case s @ SortExec(_, _, child, _)     => s.copy(child = injectBelowSort(child, transform))
    case w @ WholeStageCodegenExec(child) => w.withNewChildren(Seq(injectBelowSort(child, transform)))
    case i @ InputAdapter(child)          => i.copy(child = injectBelowSort(child, transform))
    case leaf                             => transform(leaf)
  }

  private def canPushBuildInto(
      targetBranch: SparkPlan,
      otherBranch: SparkPlan,
      probeKeys: Seq[Expression],
      smallSide: SparkPlan,
      maxBroadcastBytes: Long
  ): Boolean = {
    val probeRefs = AttributeSet(probeKeys.flatMap(_.references))
    if (probeRefs.isEmpty || !probeRefs.subsetOf(targetBranch.outputSet)) return false
    if (!probeKeys.forall(_.deterministic)) return false
    val smallBytes = stageBytes(smallSide)
    val otherBytes = stageBytes(otherBranch)
    smallBytes.exists(sb => sb > 0L && sb <= maxBroadcastBytes && otherBytes.forall(ob => sb * 2L < ob))
  }

  private def pushSmallJoinInto(
      inner: SparkPlan,
      probeKeys: Seq[Expression],
      buildKeys: Seq[Expression],
      smallSide: SparkPlan,
      maxBroadcastBytes: Long
  ): Option[SparkPlan] = inner match {
    case smj @ SortMergeJoinExec(_, _, Inner, None, a, b, _) =>
      if (canPushBuildInto(a, b, probeKeys, smallSide, maxBroadcastBytes)) {
        val build = makeBroadcastBuild(smallSide, buildKeys)
        val pushedA = injectBelowSort(a, leaf => BroadcastHashJoinExec(probeKeys, buildKeys, Inner, BuildRight, None, leaf, build, isNullAwareAntiJoin = false))
        println(s"[FP-AQORA-STAR] rotated small(${stageBytes(smallSide).getOrElse(-1L)}B) into left stream below big(${stageBytes(b).getOrElse(-1L)}B)")
        Some(smj.copy(left = pushedA))
      } else if (canPushBuildInto(b, a, probeKeys, smallSide, maxBroadcastBytes)) {
        val build = makeBroadcastBuild(smallSide, buildKeys)
        val pushedB = injectBelowSort(b, leaf => BroadcastHashJoinExec(probeKeys, buildKeys, Inner, BuildRight, None, leaf, build, isNullAwareAntiJoin = false))
        println(s"[FP-AQORA-BUSHY] rotated small(${stageBytes(smallSide).getOrElse(-1L)}B) into right subtree below big(${stageBytes(a).getOrElse(-1L)}B)")
        Some(smj.copy(right = pushedB))
      } else None
    case shj @ ShuffledHashJoinExec(_, _, Inner, _, None, a, b, _) =>
      if (canPushBuildInto(a, b, probeKeys, smallSide, maxBroadcastBytes)) {
        val build = makeBroadcastBuild(smallSide, buildKeys)
        val pushedA = BroadcastHashJoinExec(probeKeys, buildKeys, Inner, BuildRight, None, a, build, isNullAwareAntiJoin = false)
        println(s"[FP-AQORA-STAR] rotated small(${stageBytes(smallSide).getOrElse(-1L)}B) into SHJ left below big(${stageBytes(b).getOrElse(-1L)}B)")
        Some(shj.copy(left = pushedA))
      } else if (canPushBuildInto(b, a, probeKeys, smallSide, maxBroadcastBytes)) {
        val build = makeBroadcastBuild(smallSide, buildKeys)
        val pushedB = BroadcastHashJoinExec(probeKeys, buildKeys, Inner, BuildRight, None, b, build, isNullAwareAntiJoin = false)
        println(s"[FP-AQORA-BUSHY] rotated small(${stageBytes(smallSide).getOrElse(-1L)}B) into SHJ right below big(${stageBytes(a).getOrElse(-1L)}B)")
        Some(shj.copy(right = pushedB))
      } else None
    case _ => None
  }

  private def unwrapInnerJoin(plan: SparkPlan): Option[(SparkPlan, Seq[org.apache.spark.sql.catalyst.expressions.NamedExpression])] = plan match {
    case j: SortMergeJoinExec if j.joinType == Inner && j.condition.isEmpty    => Some((j, Nil))
    case j: ShuffledHashJoinExec if j.joinType == Inner && j.condition.isEmpty => Some((j, Nil))
    case ShuffleExchangeExec(_, child, _, _)                                   => unwrapInnerJoin(child)
    case ProjectExec(proj, child) if proj.forall(_.isInstanceOf[org.apache.spark.sql.catalyst.expressions.Attribute]) =>
      unwrapInnerJoin(child).map { case (j, _) => (j, proj) }
    case SortExec(_, _, child, _)     => unwrapInnerJoin(child)
    case WholeStageCodegenExec(child) => unwrapInnerJoin(child)
    case InputAdapter(child)          => unwrapInnerJoin(child)
    case _                            => None
  }

  private def tryRotate(
      outerOut: Seq[org.apache.spark.sql.catalyst.expressions.Attribute],
      innerSide: SparkPlan,
      probeKeys: Seq[Expression],
      buildKeys: Seq[Expression],
      smallSide: SparkPlan,
      maxBroadcastBytes: Long
  ): Option[SparkPlan] =
    unwrapInnerJoin(innerSide).flatMap { case (j, innerProj) =>
      pushSmallJoinInto(j, probeKeys, buildKeys, smallSide, maxBroadcastBytes).map { rot =>
        val projected = if (innerProj.nonEmpty) ProjectExec(innerProj ++ smallSide.output, rot) else rot
        ProjectExec(outerOut, projected)
      }
    }

  private def canDropExchangeSafely(plan: SparkPlan): Boolean =
    plan.find {
      case _: SortMergeJoinExec | _: ShuffledHashJoinExec => true
      case _                                              => false
    }.isEmpty

  private def rotateBushyTrees(plan: SparkPlan, maxBroadcastBytes: Long): SparkPlan = {
    if (maxBroadcastBytes <= 0L) return plan
    def rewriteJoin(p: SparkPlan): SparkPlan = p match {
      case outer @ BroadcastHashJoinExec(lk, rk, Inner, BuildRight, None, left, right, _) =>
        tryRotate(outer.output, left, lk, rk, right, maxBroadcastBytes).getOrElse(outer)
      case outer @ BroadcastHashJoinExec(lk, rk, Inner, BuildLeft, None, left, right, _) =>
        tryRotate(outer.output, right, rk, lk, left, maxBroadcastBytes).getOrElse(outer)
      case outer @ SortMergeJoinExec(lk, rk, Inner, None, left, right, _) =>
        val rotRight = tryRotate(outer.output, left, lk, rk, right, maxBroadcastBytes)
        val rotLeft = if (rotRight.isEmpty) tryRotate(outer.output, right, rk, lk, left, maxBroadcastBytes) else None
        rotRight.orElse(rotLeft).getOrElse(outer)
      case other => other
    }
    def walk(node: SparkPlan, parentAllowsDrop: Boolean): SparkPlan = node match {
      case j @ (_: SortMergeJoinExec | _: ShuffledHashJoinExec) if !parentAllowsDrop =>
        j.withNewChildren(j.children.map(walk(_, parentAllowsDrop = false)))
      case j @ (_: BroadcastHashJoinExec | _: SortMergeJoinExec) =>
        val updated = rewriteJoin(j)
        if (!updated.fastEquals(j)) updated
        else j.withNewChildren(j.children.map(walk(_, parentAllowsDrop = false)))
      case ex @ (_: ShuffleExchangeExec | _: BroadcastExchangeExec) =>
        ex.withNewChildren(ex.children.map(walk(_, parentAllowsDrop = true)))
      case other =>
        val safeChildren = parentAllowsDrop && !other.isInstanceOf[SortMergeJoinExec] && !other.isInstanceOf[ShuffledHashJoinExec]
        other.withNewChildren(other.children.map(walk(_, parentAllowsDrop = safeChildren)))
    }
    walk(plan, parentAllowsDrop = true)
  }

  private def promoteBroadcast(
      lk: Seq[Expression],
      rk: Seq[Expression],
      jt: JoinType,
      cond: Option[Expression],
      left: SparkPlan,
      right: SparkPlan,
      buildSide: BuildSide
  ): BroadcastHashJoinExec = buildSide match {
    case BuildRight =>
      BroadcastHashJoinExec(lk, rk, jt, BuildRight, cond, stripSort(left), makeBroadcastBuild(right, rk), isNullAwareAntiJoin = false)
    case BuildLeft =>
      BroadcastHashJoinExec(lk, rk, jt, BuildLeft, cond, makeBroadcastBuild(left, lk), stripSort(right), isNullAwareAntiJoin = false)
  }

  private def canBuildRight(jt: JoinType): Boolean =
    jt == Inner || jt == LeftOuter || jt == LeftSemi || jt == LeftAnti

  private def canBuildLeft(jt: JoinType): Boolean =
    jt == Inner || jt == RightOuter

  override def apply(plan: SparkPlan): SparkPlan = {
    val maxHashMb = FlashpointConf.intVal(spark, "spark.flashpoint.aqoraHashMb")
    val maxBcMb = FlashpointConf.intVal(spark, "spark.flashpoint.aqoraBroadcastMb")
    val bushyOn = FlashpointConf.bool(spark, "spark.flashpoint.aqoraBushy", default = maxHashMb > 0 || maxBcMb > 0)
    if (maxHashMb <= 0 && maxBcMb <= 0 && !bushyOn) return plan

    val maxHashBytes = maxHashMb.toLong * 1024L * 1024L
    val maxBcBytes = (if (maxBcMb > 0) maxBcMb.toLong else 192L) * 1024L * 1024L
    val rotated = if (bushyOn) rotateBushyTrees(plan, maxBcBytes) else plan

    rotated.transformUp {
      case smj @ SortMergeJoinExec(lKeys, rKeys, joinType, cond, left, right, _)
          if canBuildRight(joinType) || canBuildLeft(joinType) =>
        (stageBytes(left), stageBytes(right)) match {
          case (Some(lBytes), Some(rBytes)) =>
            val skewedStream = hasSkewedPartitions(left) || hasSkewedPartitions(right)
            val bcRatio = if (skewedStream) 3L else 6L
            val bcRight = maxBcMb > 0 && canBuildRight(joinType) && rBytes <= maxBcBytes && rBytes <= lBytes && lBytes >= rBytes * bcRatio
            val bcLeft = maxBcMb > 0 && canBuildLeft(joinType) && lBytes <= maxBcBytes && lBytes < rBytes && rBytes >= lBytes * bcRatio
            if (bcRight) {
              println(s"[FP-AQORA-BC] SMJ -> BroadcastHashJoin(BuildRight) left=${lBytes}B right=${rBytes}B skew=$skewedStream")
              promoteBroadcast(lKeys, rKeys, joinType, cond, left, right, BuildRight)
            } else if (bcLeft) {
              println(s"[FP-AQORA-BC] SMJ -> BroadcastHashJoin(BuildLeft) left=${lBytes}B right=${rBytes}B skew=$skewedStream")
              promoteBroadcast(lKeys, rKeys, joinType, cond, left, right, BuildLeft)
            } else {
              val pickLeft = maxHashMb > 0 && lBytes <= rBytes && lBytes <= maxHashBytes && canBuildLeft(joinType)
              val pickRight = maxHashMb > 0 && rBytes < lBytes && rBytes <= maxHashBytes && canBuildRight(joinType)
              if (pickLeft) {
                println(s"[FP-AQORA] SMJ -> ShuffledHashJoin(BuildLeft) left=${lBytes}B right=${rBytes}B")
                ShuffledHashJoinExec(lKeys, rKeys, joinType, BuildLeft, cond, stripSort(left), stripSort(right))
              } else if (pickRight) {
                println(s"[FP-AQORA] SMJ -> ShuffledHashJoin(BuildRight) left=${lBytes}B right=${rBytes}B")
                ShuffledHashJoinExec(lKeys, rKeys, joinType, BuildRight, cond, stripSort(left), stripSort(right))
              } else smj
            }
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
