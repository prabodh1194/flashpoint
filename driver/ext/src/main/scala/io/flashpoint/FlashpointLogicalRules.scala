package io.flashpoint

import java.io.File
import java.net.URI
import java.nio.ByteOrder
import java.nio.channels.FileChannel
import java.nio.charset.StandardCharsets
import java.nio.file.StandardOpenOption
import java.util.concurrent.{CompletableFuture, ConcurrentHashMap, Executors}
import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Add, Alias, And, Attribute, AttributeReference, BitwiseAnd, BitwiseCount, CaseWhen, Cast, Coalesce, DayOfMonth, Divide, EqualTo, ExprId, Expression, Floor, GreaterThan, Hour, If, IsNotNull, IsNull, Literal, Month, Multiply, NamedExpression, Or, RegExpExtract, ShiftLeft, ShiftRight, StartsWith, Substring, SubstringIndex, UnixSeconds}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, BitOrAgg, Complete, Count, First, Max, Min, Sum}
import org.apache.spark.sql.catalyst.plans.{Inner, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, LeafNode, LogicalPlan, Project, Repartition, RepartitionByExpression, SubqueryAlias, Union}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.types.{ByteType, DateType, DoubleType, IntegerType, LongType, ShortType, StringType, TimestampNTZType, TimestampType}
import org.apache.spark.unsafe.types.UTF8String
import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}

/** Rewrites common anchored regex extractions (`^https?://([^/]+)`) into native
 *  substring predicates so DataFusion Comet executes natively without JVM regex.
 */
case class FastRegexExtractRule(spark: SparkSession) extends Rule[LogicalPlan] {
  private val httpHostPattern = UTF8String.fromString("^https?://([^/]+)")
  private val httpPrefix = Literal.create("http://", StringType)
  private val httpsPrefix = Literal.create("https://", StringType)
  private val slashDelim = Literal.create("/", StringType)
  private val emptyStr = Literal.create("", StringType)
  private val nullStr = Literal.create(null, StringType)

  private def isHttpHostRegex(regexp: Expression, idx: Expression): Boolean = (regexp, idx) match {
    case (Literal(v: UTF8String, StringType), Literal(1, IntegerType)) => v == httpHostPattern
    case _                                                             => false
  }

  private def fastHostExpr(subj: Expression): Expression = {
    val httpHost = SubstringIndex(Substring(subj, Literal(8), Literal(Int.MaxValue)), slashDelim, Literal(1))
    val httpsHost = SubstringIndex(Substring(subj, Literal(9), Literal(Int.MaxValue)), slashDelim, Literal(1))
    CaseWhen(
      Seq(
        (StartsWith(subj, httpPrefix), httpHost),
        (StartsWith(subj, httpsPrefix), httpsHost)
      ),
      Some(If(IsNull(subj), nullStr, emptyStr))
    )
  }

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!FlashpointConf.bool(spark, "spark.flashpoint.planExt.enabled", default = true) ||
        !FlashpointConf.bool(spark, "spark.flashpoint.fastRegex", default = true)) return plan
    plan.transformUp {
      case lp =>
        lp.transformExpressionsUp {
          case RegExpExtract(subj, re, idx) if isHttpHostRegex(re, idx) =>
            fastHostExpr(subj)
        }
    }
  }
}

/** Collapses compatible single-table LeftOuter self-join aggregate enrichments into
 *  one filtered multi-aggregate pass + weighted rollup when outer groups derive from join keys.
 */
case class SelfJoinAggregateCollapseRule(spark: SparkSession) extends Rule[LogicalPlan] {

  private case class ScanInfo(
      leaf: LogicalPlan,
      exprMap: Map[org.apache.spark.sql.catalyst.expressions.ExprId, Expression],
      filterOpt: Option[Expression]
  )

  private def substExpr(expr: Expression, map: Map[org.apache.spark.sql.catalyst.expressions.ExprId, Expression]): Expression =
    expr.transformUp {
      case a: Attribute if map.contains(a.exprId) => map(a.exprId)
    }

  private def extractScan(plan: LogicalPlan): Option[ScanInfo] = {
    def walk(
        node: LogicalPlan,
        curMap: Map[org.apache.spark.sql.catalyst.expressions.ExprId, Expression],
        preds: Seq[Expression]
    ): Option[(LogicalPlan, Map[org.apache.spark.sql.catalyst.expressions.ExprId, Expression], Seq[Expression])] = node match {
      case l: LeafNode =>
        Some((l, curMap, preds))
      case Filter(cond, child) =>
        walk(child, curMap, preds) match {
          case Some((leaf, cMap, cPreds)) => Some((leaf, cMap, cPreds :+ substExpr(cond, cMap)))
          case None                       => None
        }
      case Project(projList, child) =>
        walk(child, curMap, preds).map { case (leaf, cMap, cPreds) =>
          val updatedMap = cMap ++ projList.collect {
            case a @ Alias(inner, _) => a.exprId -> substExpr(inner, cMap)
          }.toMap
          (leaf, updatedMap, cPreds)
        }
      case _ => None
    }
    walk(plan, Map.empty, Nil).map { case (leaf, map, preds) =>
      ScanInfo(leaf, map, preds.reduceOption(And))
    }
  }

  private def splitConj(expr: Expression): Seq[Expression] = expr match {
    case And(l, r) => splitConj(l) ++ splitConj(r)
    case other     => Seq(other)
  }

  private def replaceMatchingExprs(expr: Expression, targets: Seq[(Expression, Attribute)]): Option[Expression] = {
    def go(e: Expression): Option[Expression] = {
      targets.find(_._1.semanticEquals(e)) match {
        case Some((_, attr)) => Some(attr)
        case None =>
          e match {
            case _: Attribute => None
            case _ =>
              val newChildren = e.children.map(go)
              if (newChildren.exists(_.isEmpty)) None
              else Some(e.withNewChildren(newChildren.map(_.get)))
          }
      }
    }
    go(expr)
  }

  private def tryCollapse(outerAgg: Aggregate): Option[LogicalPlan] = {
    val (outerProjMap, joinNode) = outerAgg.child match {
      case Project(pList, j: Join) =>
        val pMap = pList.collect { case a @ Alias(e, _) => a.exprId -> e }.toMap
        (pMap, j)
      case j: Join =>
        (Map.empty[org.apache.spark.sql.catalyst.expressions.ExprId, Expression], j)
      case _ => return None
    }

    val (leftBranch, rightAgg, condOpt) = joinNode match {
      case Join(l, r: Aggregate, LeftOuter, c, _) => (l, r, c)
      case _                                     => return None
    }
    val joinCond = condOpt.getOrElse(return None)

    val lInfo = extractScan(leftBranch).getOrElse(return None)
    val rInfo = extractScan(rightAgg.child).getOrElse(return None)
    if (lInfo.leaf.output.length != rInfo.leaf.output.length) return None
    if (!lInfo.leaf.canonicalized.fastEquals(rInfo.leaf.canonicalized)) return None

    val rToLBase: Map[org.apache.spark.sql.catalyst.expressions.ExprId, Expression] =
      rInfo.leaf.output.zip(lInfo.leaf.output).map { case (ra, la) => ra.exprId -> la }.toMap

    def toLeftBaseFromRight(e: Expression): Expression =
      substExpr(substExpr(e, rInfo.exprMap), rToLBase)

    def toLeftBaseFromLeft(e: Expression): Expression =
      substExpr(substExpr(e, outerProjMap), lInfo.exprMap)

    val rightOutMap: Map[org.apache.spark.sql.catalyst.expressions.ExprId, Expression] =
      rightAgg.aggregateExpressions.collect {
        case a @ Alias(e, _) => a.exprId -> e
        case attr: Attribute => attr.exprId -> attr
      }.toMap

    val rGroupsBase = rightAgg.groupingExpressions.map(toLeftBaseFromRight)
    val joinPairs = splitConj(joinCond).collect {
      case EqualTo(lSide, rSide: Attribute) if rightOutMap.contains(rSide.exprId) =>
        (toLeftBaseFromLeft(lSide), toLeftBaseFromRight(rightOutMap(rSide.exprId)))
      case EqualTo(rSide: Attribute, lSide) if rightOutMap.contains(rSide.exprId) =>
        (toLeftBaseFromLeft(lSide), toLeftBaseFromRight(rightOutMap(rSide.exprId)))
    }
    if (joinPairs.length != rightAgg.groupingExpressions.length || joinPairs.isEmpty) return None
    val matchedKeys = rGroupsBase.flatMap { rg =>
      joinPairs.find(_._2.semanticEquals(rg)).map(_._1)
    }
    if (matchedKeys.length != rGroupsBase.length) return None

    val lCond = lInfo.filterOpt.getOrElse(Literal.TrueLiteral)
    val rRawCond = rInfo.filterOpt.map(c => substExpr(c, rToLBase)).getOrElse(Literal.TrueLiteral)
    val baseFilterCond = if (lCond == Literal.TrueLiteral || rRawCond == Literal.TrueLiteral) Literal.TrueLiteral else Or(lCond, rRawCond)
    val filteredScan = if (baseFilterCond == Literal.TrueLiteral) lInfo.leaf else Filter(baseFilterCond, lInfo.leaf)

    val stage1KeyAliases = matchedKeys.zipWithIndex.map { case (expr, idx) =>
      Alias(expr, s"_fp_sj_k_$idx")()
    }
    val keyTargets = matchedKeys.zip(stage1KeyAliases.map(_.toAttribute))

    val fCntAlias = Alias(
      AggregateExpression(Count(Literal(1)), Complete, isDistinct = false, filter = if (lCond == Literal.TrueLiteral) None else Some(lCond)),
      "_fp_sj_fcnt"
    )()
    val stage1ExtraAggs = scala.collection.mutable.ArrayBuffer[NamedExpression](fCntAlias)
    val rightAttrToStage1 = scala.collection.mutable.Map[org.apache.spark.sql.catalyst.expressions.ExprId, Attribute]()

    val stage2AggExprs = scala.collection.mutable.ArrayBuffer[NamedExpression]()
    val rightOutputIds = rightAgg.output.map(_.exprId).toSet

    for (ne <- outerAgg.aggregateExpressions) {
      val ok = ne match {
        case _: Attribute =>
          replaceMatchingExprs(toLeftBaseFromLeft(ne), keyTargets).exists { mapped =>
            stage2AggExprs += Alias(mapped, ne.name)(exprId = ne.exprId)
            true
          }
        case Alias(inner, aliasName) =>
          val keyMapped =
            if (inner.exists(_.isInstanceOf[AggregateExpression])) None
            else replaceMatchingExprs(toLeftBaseFromLeft(inner), keyTargets)
          keyMapped match {
            case Some(mapped) =>
              stage2AggExprs += Alias(mapped, aliasName)(exprId = ne.exprId)
              true
            case None =>
              val rewrittenInner = Try {
                inner.transformUp {
                  case ae @ AggregateExpression(Count(children), Complete, false, _, _)
                      if children.length == 1 && !ae.exists { case a: Attribute => rightOutputIds.contains(a.exprId); case _ => false } =>
                    children.head match {
                      case _: Literal => AggregateExpression(Sum(fCntAlias.toAttribute), Complete, isDistinct = false, filter = None)
                      case arg =>
                        val argBase = toLeftBaseFromLeft(arg)
                        val cIdx = stage1ExtraAggs.length
                        val s1 = Alias(
                          AggregateExpression(Count(argBase), Complete, isDistinct = false, filter = if (lCond == Literal.TrueLiteral) None else Some(lCond)),
                          s"_fp_sj_lc_$cIdx"
                        )()
                        stage1ExtraAggs += s1
                        AggregateExpression(Sum(s1.toAttribute), Complete, isDistinct = false, filter = None)
                    }
                  case ae @ AggregateExpression(Average(arg, _), Complete, false, _, _) =>
                    arg match {
                      case ra: Attribute if rightOutputIds.contains(ra.exprId) =>
                        val s1Attr = rightAttrToStage1.getOrElseUpdate(
                          ra.exprId, {
                            rightOutMap(ra.exprId) match {
                              case AggregateExpression(Average(rArg, _), Complete, false, _, _) =>
                                val rBaseArg = toLeftBaseFromRight(rArg)
                                val idx = stage1ExtraAggs.length
                                val s1Avg = Alias(
                                  AggregateExpression(Average(rBaseArg), Complete, isDistinct = false, filter = if (rRawCond == Literal.TrueLiteral) None else Some(rRawCond)),
                                  s"_fp_sj_ravg_$idx"
                                )()
                                stage1ExtraAggs += s1Avg
                                s1Avg.toAttribute
                              case _ => throw new IllegalArgumentException("unsupported right agg")
                            }
                          }
                        )
                        val numSum = AggregateExpression(
                          Sum(Multiply(Cast(fCntAlias.toAttribute, DoubleType), s1Attr)),
                          Complete,
                          isDistinct = false,
                          filter = Some(IsNotNull(s1Attr))
                        )
                        val denSum = AggregateExpression(
                          Sum(Cast(fCntAlias.toAttribute, DoubleType)),
                          Complete,
                          isDistinct = false,
                          filter = Some(IsNotNull(s1Attr))
                        )
                        Divide(numSum, denSum)
                      case lArg =>
                        val lBaseRaw = Cast(toLeftBaseFromLeft(lArg), DoubleType)
                        val lBaseGuarded = if (lCond == Literal.TrueLiteral) lBaseRaw else If(lCond, lBaseRaw, Literal(null, DoubleType))
                        val idx = stage1ExtraAggs.length
                        val s1Sum = Alias(
                          AggregateExpression(Sum(lBaseGuarded), Complete, isDistinct = false, filter = None),
                          s"_fp_sj_sum_$idx"
                        )()
                        val s1Cnt = Alias(
                          AggregateExpression(Count(lBaseGuarded), Complete, isDistinct = false, filter = None),
                          s"_fp_sj_cnt_$idx"
                        )()
                        stage1ExtraAggs += s1Sum
                        stage1ExtraAggs += s1Cnt
                        Divide(
                          AggregateExpression(Sum(s1Sum.toAttribute), Complete, isDistinct = false, filter = None),
                          Cast(AggregateExpression(Sum(s1Cnt.toAttribute), Complete, isDistinct = false, filter = None), DoubleType)
                        )
                    }
                  case ae: AggregateExpression =>
                    throw new IllegalArgumentException(s"unsupported agg: $ae")
                }
              }
              rewrittenInner.toOption.exists { finalExpr =>
                val finalClean = finalExpr.transformUp {
                  case a: Attribute if !stage1ExtraAggs.exists(_.exprId == a.exprId) && !keyTargets.exists(_._2.exprId == a.exprId) =>
                    replaceMatchingExprs(toLeftBaseFromLeft(a), keyTargets).getOrElse(return None)
                }
                stage2AggExprs += Alias(finalClean, aliasName)(exprId = ne.exprId)
                true
              }
          }
        case _ => false
      }
      if (!ok) return None
    }

    val stage2Groups = outerAgg.groupingExpressions.map { ge =>
      replaceMatchingExprs(toLeftBaseFromLeft(ge), keyTargets).getOrElse(return None)
    }

    val stage1Agg = Aggregate(matchedKeys, stage1KeyAliases ++ stage1ExtraAggs.toSeq, filteredScan)
    val stage1Filtered = Filter(GreaterThan(fCntAlias.toAttribute, Literal(0L)), stage1Agg)
    val stage2Agg = Aggregate(stage2Groups, stage2AggExprs.toSeq, stage1Filtered)
    if (stage2Agg.resolved) Some(stage2Agg) else None
  }

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!FlashpointConf.bool(spark, "spark.flashpoint.planExt.enabled", default = true) ||
        !FlashpointConf.bool(spark, "spark.flashpoint.selfJoinCollapse", default = true)) return plan
    plan.transformUp {
      case agg: Aggregate => tryCollapse(agg).getOrElse(agg)
    }
  }
}

/** Checks Parquet column statistics via mmap `.fpsidecar` first (zero Thrift decode),
 *  falling back to parallel `ParquetFileReader` footer reads across input files.
 */
object ParquetDomainBounds {
  private val cache = new ConcurrentHashMap[String, Option[(Long, Long)]]()
  private val MaxFilesToInspect = 2048
  private val SidecarMagic = "FPSIDEC1".getBytes(StandardCharsets.US_ASCII)
  private val footerPool = Executors.newFixedThreadPool(16, (r: Runnable) => {
    val t = new Thread(r, "fp-parquet-bounds")
    t.setDaemon(true)
    t
  })

  private def tryReadSidecarBounds(filePath: String, colName: String): Option[(Long, Long)] = {
    val localPath = if (filePath.startsWith("file:")) {
      Try(new File(URI.create(filePath)).getPath).getOrElse(return None)
    } else if (filePath.startsWith("/")) {
      filePath
    } else {
      return None
    }
    val sidecar = new File(s"$localPath.fpsidecar")
    if (!sidecar.isFile || sidecar.length() < 32L) return None
    Try {
      val ch = FileChannel.open(sidecar.toPath, StandardOpenOption.READ)
      try {
        val buf = ch.map(FileChannel.MapMode.READ_ONLY, 0L, math.min(sidecar.length(), 1024L * 1024L))
        buf.order(ByteOrder.LITTLE_ENDIAN)
        val magic = new Array[Byte](8)
        buf.get(magic)
        if (!java.util.Arrays.equals(magic, SidecarMagic)) return None
        buf.getLong() // source_file_len
        buf.getLong() // source_mtime_ns
        buf.getInt()  // num_row_groups
        val numBounds = buf.getInt()
        var i = 0
        while (i < numBounds) {
          val nameLen = buf.getShort() & 0xffff
          val nameBytes = new Array[Byte](nameLen)
          buf.get(nameBytes)
          val minV = buf.getLong()
          val maxV = buf.getLong()
          if (new String(nameBytes, StandardCharsets.UTF_8).equalsIgnoreCase(colName)) {
            return Some((minV, maxV))
          }
          i += 1
        }
        None
      } finally {
        ch.close()
      }
    }.toOption.flatten
  }

  private def inspectSingleFile(
      p: String,
      colName: String,
      maxInclusive: Long,
      hconf: org.apache.hadoop.conf.Configuration
  ): Option[(Long, Long)] = {
    tryReadSidecarBounds(p, colName) match {
      case Some((minV, maxV)) =>
        return if (minV >= 0L && maxV <= maxInclusive) Some((minV, maxV)) else None
      case None => ()
    }
    val reader = ParquetFileReader.open(HadoopInputFile.fromPath(new Path(p), hconf))
    try {
      var fileMin = Long.MaxValue
      var fileMax = Long.MinValue
      var saw = false
      val blocks = reader.getFooter.getBlocks.asScala
      for (blk <- blocks) {
        val colChunk = blk.getColumns.asScala
          .find(_.getPath.toDotString.equalsIgnoreCase(colName))
          .getOrElse(return None)
        val stats = colChunk.getStatistics
        if (stats == null || stats.isEmpty) return None
        if (stats.hasNonNullValue) {
          val minV = stats.genericGetMin() match {
            case n: java.lang.Number => n.longValue()
            case _                   => return None
          }
          val maxV = stats.genericGetMax() match {
            case n: java.lang.Number => n.longValue()
            case _                   => return None
          }
          if (minV < 0L || maxV > maxInclusive) return None
          if (minV < fileMin) fileMin = minV
          if (maxV > fileMax) fileMax = maxV
          saw = true
        } else if (!(stats.isNumNullsSet && stats.getNumNulls == blk.getRowCount)) {
          return None
        }
      }
      if (saw) Some((fileMin, fileMax)) else None
    } finally {
      reader.close()
    }
  }

  def boundedIntRange(
      spark: SparkSession,
      hfs: HadoopFsRelation,
      colName: String,
      maxInclusive: Long
  ): Option[(Long, Long)] = {
    val filePaths = Try(hfs.location.inputFiles.toSeq).getOrElse(Nil)
    if (filePaths.isEmpty || filePaths.length > MaxFilesToInspect) return None
    val parqPaths = filePaths.filter(_.endsWith(".parquet"))
    if (parqPaths.length != filePaths.length) return None

    val cacheKey = s"${parqPaths.sorted.mkString("|")}::$colName::$maxInclusive"
    Option(cache.get(cacheKey)) match {
      case Some(cached) => return cached
      case None         => ()
    }

    val hconf = spark.sessionState.newHadoopConfWithOptions(hfs.options)
    val computed = Try {
      val futures = parqPaths.map { p =>
        CompletableFuture.supplyAsync(() => inspectSingleFile(p, colName, maxInclusive, hconf), footerPool)
      }
      var globalMin = Long.MaxValue
      var globalMax = Long.MinValue
      var sawStats = false
      for (f <- futures) {
        f.join() match {
          case Some((minV, maxV)) =>
            if (minV < globalMin) globalMin = minV
            if (maxV > globalMax) globalMax = maxV
            sawStats = true
          case None => return None
        }
      }
      if (sawStats && globalMin >= 0L && globalMax <= maxInclusive) Some((globalMin, globalMax)) else None
    } match {
      case Success(res) => res
      case Failure(e) =>
        System.err.println(s"[FP-PARQUET-BOUNDS] $colName inspection failed: ${e.getClass.getSimpleName}: ${e.getMessage}")
        None
    }

    cache.putIfAbsent(cacheKey, computed)
    computed
  }
}

/** Replaces COUNT(DISTINCT integral_col) with multi-lane BitOrAgg + BitwiseCount when Parquet
 *  column statistics prove 0 <= col < 384 (up to 6 INT64 lanes), collapsing 4-stage distinct shuffles.
 */
case class ParquetStatsBitmaskDistinctRule(spark: SparkSession) extends Rule[LogicalPlan] {
  private val MaxBitmaskDomain = 383L

  private def stripNumericCast(e: Expression): Option[AttributeReference] = e match {
    case a: AttributeReference => Some(a)
    case Cast(inner, dt, _, _) if isIntegral(dt) => stripNumericCast(inner)
    case _ => None
  }

  private def isIntegral(dt: org.apache.spark.sql.types.DataType): Boolean =
    dt == ByteType || dt == ShortType || dt == IntegerType || dt == LongType

  private def resolveBounds(plan: LogicalPlan, target: AttributeReference): Option[(Long, Long)] = {
    def walk(node: LogicalPlan, attrId: org.apache.spark.sql.catalyst.expressions.ExprId): Option[(Long, Long)] = node match {
      case LogicalRelation(hfs: HadoopFsRelation, out, _, _, _) =>
        out.find(_.exprId == attrId).flatMap(a => ParquetDomainBounds.boundedIntRange(spark, hfs, a.name, MaxBitmaskDomain))
      case Filter(_, child)              => walk(child, attrId)
      case SubqueryAlias(_, child)       => walk(child, attrId)
      case Repartition(_, _, child)      => walk(child, attrId)
      case RepartitionByExpression(_, child, _, _) => walk(child, attrId)
      case Project(projList, child) =>
        projList.find(_.exprId == attrId) match {
          case Some(a: AttributeReference) => walk(child, a.exprId)
          case Some(Alias(inner, _)) =>
            stripNumericCast(inner).flatMap(src => walk(child, src.exprId))
          case _ => None
        }
      case Join(left, _, Inner | LeftOuter | LeftSemi | LeftAnti, _, _) if left.output.exists(_.exprId == attrId) =>
        walk(left, attrId)
      case Join(_, right, Inner | RightOuter, _, _) if right.output.exists(_.exprId == attrId) =>
        walk(right, attrId)
      case Union(children, _, _) if children.nonEmpty =>
        val idx = node.output.indexWhere(_.exprId == attrId)
        if (idx < 0) return None
        val bounds = children.flatMap { c =>
          if (idx < c.output.length) walk(c, c.output(idx).exprId) else None
        }
        if (bounds.length == children.length) {
          Some((bounds.map(_._1).min, bounds.map(_._2).max))
        } else {
          None
        }
      case _ => None
    }
    walk(plan, target.exprId)
  }

  private def rewriteAggregate(agg: Aggregate): Option[LogicalPlan] = {
    if (!agg.resolved) return None
    val rewrittenAggs = scala.collection.mutable.ArrayBuffer[NamedExpression]()
    val projExprs = scala.collection.mutable.ArrayBuffer[NamedExpression]()
    var changed = false

    agg.aggregateExpressions.foreach { ne =>
      val hasTargetDistinct = ne.exists {
        case AggregateExpression(Count(Seq(arg)), Complete, true, _, _) if stripNumericCast(arg).exists(a => isIntegral(a.dataType)) => true
        case _ => false
      }
      if (!hasTargetDistinct) {
        rewrittenAggs += ne
        projExprs += ne.toAttribute
      } else {
        var neChanged = false
        val laneReplacements = scala.collection.mutable.ListBuffer[(Attribute, Expression)]()
        val transformed = ne.transformUp {
          case ae @ AggregateExpression(Count(Seq(arg)), Complete, true, filterOpt, _) =>
            val attrOpt = stripNumericCast(arg).filter(a => isIntegral(a.dataType))
            val boundsOpt = attrOpt.flatMap(a => resolveBounds(agg.child, a))
            boundsOpt match {
              case Some((_, maxVal)) =>
                val numLanes = ((maxVal / 64L) + 1L).toInt
                val col64 = Cast(arg, LongType)
                val laneAttrs = (0 until numLanes).map { laneIdx =>
                  val pred = And(IsNotNull(col64), EqualTo(ShiftRight(col64, Literal(6)), Literal(laneIdx.toLong)))
                  val bitOffset = Cast(BitwiseAnd(col64, Literal(63L)), IntegerType)
                  val guardedBit = If(pred, ShiftLeft(Literal(1L), bitOffset), Literal(0L))
                  val bitOrExpr = AggregateExpression(BitOrAgg(guardedBit), Complete, isDistinct = false, filter = filterOpt)
                  val laneAlias = Alias(Coalesce(Seq(bitOrExpr, Literal(0L))), s"_fp_bm_${math.abs(ae.hashCode())}_$laneIdx")()
                  rewrittenAggs += laneAlias
                  laneAlias.toAttribute
                }
                val sumExpr = laneAttrs
                  .map(la => Cast(BitwiseCount(la), LongType): Expression)
                  .reduceLeft(Add(_, _))
                val proxyAttr = laneAttrs.head
                laneReplacements += (proxyAttr -> sumExpr)
                neChanged = true
                changed = true
                sumExpr
              case None => ae
            }
        }
        if (!neChanged) {
          rewrittenAggs += ne
          projExprs += ne.toAttribute
        } else {
          transformed match {
            case Alias(inner, name) =>
              val postInner = inner.transformUp {
                case ae: AggregateExpression =>
                  val passAlias = Alias(ae, s"_fp_bm_pass_${ae.hashCode()}")()
                  rewrittenAggs += passAlias
                  passAlias.toAttribute
              }
              projExprs += Alias(postInner, name)(exprId = ne.exprId)
            case _ =>
              rewrittenAggs += ne
              projExprs += ne.toAttribute
          }
        }
      }
    }

    if (!changed) return None
    val newAgg = agg.copy(aggregateExpressions = rewrittenAggs.toSeq)
    val proj = Project(projExprs.toSeq, newAgg)
    if (proj.resolved) Some(proj) else None
  }

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!FlashpointConf.bool(spark, "spark.flashpoint.planExt.enabled", default = true) ||
        !FlashpointConf.bool(spark, "spark.flashpoint.bitmaskDistinct", default = true)) return plan
    plan.transformUp {
      case agg: Aggregate => rewriteAggregate(agg).getOrElse(agg)
    }
  }
}

/** Hoists repeated calendar extractions (MONTH/DAY/HOUR) on Timestamp columns into a single
 *  integer epoch-hour bucket key inside pre-aggregation, evaluating Gregorian calendars only once per bucket.
 */
case class TimestampBucketHoistRule(spark: SparkSession) extends Rule[LogicalPlan] {
  private def unwrapDateTs(e: Expression): Option[Attribute] = e match {
    case a: Attribute                                          => Some(a)
    case Cast(inner, dt, _, _) if dt == DateType               => unwrapDateTs(inner)
    case _                                                     => None
  }

  private def calendarExtractorsCount(expr: Expression, target: Attribute): Int = {
    var cnt = 0
    expr.foreach {
      case Month(child) if unwrapDateTs(child).exists(_.exprId == target.exprId)      => cnt += 1
      case DayOfMonth(child) if unwrapDateTs(child).exists(_.exprId == target.exprId) => cnt += 1
      case Hour(a: Attribute, _) if a.exprId == target.exprId                         => cnt += 1
      case _                                                                          => ()
    }
    cnt
  }

  private def findCalendarTarget(groups: Seq[Expression]): Option[Attribute] = {
    val tsAttrs = groups.flatMap { g =>
      g.collect {
        case a: Attribute
            if (a.dataType == TimestampType || a.dataType == TimestampNTZType) &&
              !a.name.startsWith("_fp_ts_") =>
          a
      }
    }.distinct
    tsAttrs.find(a => groups.map(calendarExtractorsCount(_, a)).sum >= 2)
  }

  private def substTs(e: Expression, target: Attribute, replacement: Attribute): Expression =
    e.transformUp {
      case a: Attribute if a.exprId == target.exprId => replacement
    }

  private def inlineProjectAttrs(e: Expression, projMap: Map[ExprId, Expression]): Expression =
    e.transformUp {
      case a: Attribute if projMap.contains(a.exprId) => projMap(a.exprId)
    }

  private def rewriteAggregate(agg: Aggregate): Option[LogicalPlan] = {
    if (!agg.resolved) return None
    // Spark's Analyzer often hoists `MONTH(ts)*10000 + ...` into a child Project `_groupingexpression`.
    val (projMap, grandChildOpt) = agg.child match {
      case Project(projList, grandChild) =>
        val map = projList.collect {
          case a @ Alias(inner, _) if inner.exists {
                case _: Month | _: DayOfMonth | _: Hour => true
                case _                                  => false
              } =>
            a.exprId -> inner
        }.toMap
        (map, Some((projList, grandChild)))
      case _ => (Map.empty[ExprId, Expression], None)
    }

    val expandedGroups = agg.groupingExpressions.map(inlineProjectAttrs(_, projMap))
    val tsAttr = findCalendarTarget(expandedGroups).getOrElse(return None)

    val stage1Child: LogicalPlan = if (agg.child.outputSet.contains(tsAttr)) {
      agg.child
    } else {
      grandChildOpt match {
        case Some((projList, grandChild)) if grandChild.outputSet.contains(tsAttr) =>
          Project(projList :+ tsAttr, grandChild)
        case _ => return None
      }
    }

    val epochSecs = tsAttr.dataType match {
      case TimestampType    => UnixSeconds(tsAttr)
      case TimestampNTZType => UnixSeconds(Cast(tsAttr, TimestampType))
      case _                => return None
    }
    // 900s (15-min) epochs remain exact in every IANA timezone worldwide (including +05:30 / +05:45 / DST).
    val bucketExpr = Floor(Divide(Cast(epochSecs, DoubleType), Literal(900.0)))
    val bucketAlias = Alias(bucketExpr, s"_fp_hr_${tsAttr.name}")()
    val sampleTsAlias = Alias(AggregateExpression(First(tsAttr, ignoreNulls = true), Complete, isDistinct = false), s"_fp_ts_${tsAttr.name}")()

    val tsGroupIds = agg.groupingExpressions.zip(expandedGroups).collect {
      case (orig: Attribute, exp) if exp.exists { case a: Attribute => a.exprId == tsAttr.exprId; case _ => false } =>
        orig.exprId
    }.toSet
    def referencesTs(orig: Expression, expanded: Expression): Boolean = orig match {
      case a: Attribute if tsGroupIds.contains(a.exprId) => true
      case _ => expanded.exists { case a: Attribute => a.exprId == tsAttr.exprId; case _ => false }
    }

    val nonTsGroups = agg.groupingExpressions.zip(expandedGroups).collect {
      case (orig, exp) if !referencesTs(orig, exp) => orig
    }
    val nonTsAliases = nonTsGroups.zipWithIndex.map {
      case (a: Attribute, _) => a
      case (e, idx)          => Alias(e, s"_fp_grp_$idx")()
    }
    val nonTsMap = nonTsGroups.zip(nonTsAliases.map(_.toAttribute))

    val innerAggs = scala.collection.mutable.ArrayBuffer[NamedExpression](sampleTsAlias)
    val outerAggs = scala.collection.mutable.ArrayBuffer[NamedExpression]()

    for (ne <- agg.aggregateExpressions) {
      ne match {
        case attr: Attribute if nonTsGroups.exists(_.semanticEquals(attr)) =>
          outerAggs += ne
        case Alias(inner, name) if !inner.exists(_.isInstanceOf[AggregateExpression]) =>
          val expandedInner = inlineProjectAttrs(inner, projMap)
          val mappedNonTs = nonTsMap.find(_._1.semanticEquals(inner)).map(_._2)
          val rebuilt = mappedNonTs.getOrElse(substTs(expandedInner, tsAttr, sampleTsAlias.toAttribute))
          outerAggs += Alias(rebuilt, name)(exprId = ne.exprId)
        case Alias(inner, name) =>
          val ok = Try {
            val outerInner = inner.transformUp {
              case AggregateExpression(Average(arg, _), Complete, false, fOpt, _) =>
                val guardArg = fOpt.map(f => If(f, Cast(arg, DoubleType), Literal(null, DoubleType))).getOrElse(Cast(arg, DoubleType))
                val s1Sum = Alias(AggregateExpression(Sum(guardArg), Complete, isDistinct = false), s"_fp_tsum_${innerAggs.length}")()
                val s1Cnt = Alias(AggregateExpression(Count(guardArg), Complete, isDistinct = false), s"_fp_tcnt_${innerAggs.length}")()
                innerAggs += s1Sum
                innerAggs += s1Cnt
                Divide(
                  AggregateExpression(Sum(s1Sum.toAttribute), Complete, isDistinct = false),
                  Cast(AggregateExpression(Sum(s1Cnt.toAttribute), Complete, isDistinct = false), DoubleType)
                )
              case AggregateExpression(Sum(arg, _), Complete, false, fOpt, _) =>
                val s1 = Alias(AggregateExpression(Sum(arg), Complete, isDistinct = false, filter = fOpt), s"_fp_sum_${innerAggs.length}")()
                innerAggs += s1
                AggregateExpression(Sum(s1.toAttribute), Complete, isDistinct = false)
              case AggregateExpression(Count(children), Complete, false, fOpt, _) =>
                val s1 = Alias(AggregateExpression(Count(children), Complete, isDistinct = false, filter = fOpt), s"_fp_cnt_${innerAggs.length}")()
                innerAggs += s1
                AggregateExpression(Sum(s1.toAttribute), Complete, isDistinct = false)
              case AggregateExpression(Min(arg), Complete, false, fOpt, _) =>
                val s1 = Alias(AggregateExpression(Min(arg), Complete, isDistinct = false, filter = fOpt), s"_fp_min_${innerAggs.length}")()
                innerAggs += s1
                AggregateExpression(Min(s1.toAttribute), Complete, isDistinct = false)
              case AggregateExpression(Max(arg), Complete, false, fOpt, _) =>
                val s1 = Alias(AggregateExpression(Max(arg), Complete, isDistinct = false, filter = fOpt), s"_fp_max_${innerAggs.length}")()
                innerAggs += s1
                AggregateExpression(Max(s1.toAttribute), Complete, isDistinct = false)
              case AggregateExpression(BitOrAgg(arg), Complete, false, fOpt, _) =>
                val s1 = Alias(AggregateExpression(BitOrAgg(arg), Complete, isDistinct = false, filter = fOpt), s"_fp_bor_${innerAggs.length}")()
                innerAggs += s1
                AggregateExpression(BitOrAgg(s1.toAttribute), Complete, isDistinct = false)
              case ae: AggregateExpression =>
                throw new IllegalArgumentException(s"unsupported inner agg: $ae")
            }
            outerAggs += Alias(outerInner, name)(exprId = ne.exprId)
          }
          if (ok.isFailure) return None
        case _ => return None
      }
    }

    val innerGroups = nonTsGroups :+ bucketExpr
    val innerGroupOutputs = nonTsAliases :+ bucketAlias
    val stage1 = Aggregate(innerGroups, innerGroupOutputs ++ innerAggs.toSeq, stage1Child)
    val outerGroups = agg.groupingExpressions.zip(expandedGroups).map { case (orig, exp) =>
      nonTsMap.find(_._1.semanticEquals(orig)).map(_._2).getOrElse(substTs(exp, tsAttr, sampleTsAlias.toAttribute))
    }
    val stage2 = Aggregate(outerGroups, outerAggs.toSeq, stage1)
    if (stage2.resolved) Some(stage2) else None
  }

  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (!FlashpointConf.bool(spark, "spark.flashpoint.planExt.enabled", default = true) ||
        !FlashpointConf.bool(spark, "spark.flashpoint.timestampHoist", default = true)) return plan
    plan.transformUp {
      case agg: Aggregate => rewriteAggregate(agg).getOrElse(agg)
    }
  }
}
