package io.flashpoint

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Attribute, CaseWhen, Cast, Divide, EqualTo, Expression, GreaterThan, If, IsNotNull, IsNull, Literal, Multiply, NamedExpression, Or, RegExpExtract, StartsWith, Substring, SubstringIndex}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Average, Complete, Count, Sum}
import org.apache.spark.sql.catalyst.plans.LeftOuter
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, LeafNode, LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.types.{DoubleType, IntegerType, StringType}
import org.apache.spark.unsafe.types.UTF8String
import scala.util.Try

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
