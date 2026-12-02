package org.apache.spark.sql.execution.joins

import org.apache.spark.sql.execution.adaptive.BroadcastQueryStageExec
import org.apache.spark.sql.types.{DataType, DateType, IntegerType, LongType, ShortType, StringType}
import scala.util.Try

object BroadcastKeyExtractor {
  private val maxCollectBytes = 1024L * 1024L

  private def readTypedKey(row: org.apache.spark.sql.catalyst.InternalRow, dataType: DataType): Any =
    dataType match {
      case LongType    => row.getLong(0)
      case IntegerType => row.getInt(0)
      case ShortType   => row.getShort(0)
      case DateType    => row.getInt(0)
      case StringType  => row.getUTF8String(0).clone()
      case _           => null
    }

  private def extractFromCollectedRows(
      stage: BroadcastQueryStageExec,
      dataType: DataType,
      maxRows: Int
  ): Option[Either[Boolean, Array[Any]]] = {
    val dataSize = stage.broadcast.metrics.get("dataSize").map(_.value).getOrElse(-1L)
    if (dataSize > maxCollectBytes) return None
    val rows = Try(stage.broadcast.executeCollect()).getOrElse(return None)
    if (rows.isEmpty) return Some(Left(true))
    if (rows.length > maxRows) return None
    val dedup = scala.collection.mutable.LinkedHashSet.empty[Any]
    var i = 0
    while (i < rows.length && dedup.size <= maxRows) {
      val row = rows(i)
      if (!row.isNullAt(0)) {
        val v = readTypedKey(row, dataType)
        if (v != null) dedup += v
      }
      i += 1
    }
    if (dedup.size > maxRows) None else Some(Right(dedup.toArray))
  }

  def extractScalarKeys(
      stage: BroadcastQueryStageExec,
      dataType: DataType,
      maxInSetRows: Int
  ): Option[Either[Boolean, Array[Any]]] = {
    if (!stage.isMaterialized) return None
    val bc = Try(stage.broadcast.executeBroadcast[Any]()).getOrElse(return None)
    bc.value match {
      case EmptyHashedRelation =>
        Some(Left(true))
      case hr: HashedRelation =>
        val ro = hr.asReadOnlyCopy()
        val isLongHr = hr.isInstanceOf[LongHashedRelation]
        val dedup = scala.collection.mutable.LinkedHashSet.empty[Any]
        val iter = ro.keys()
        while (iter.hasNext && dedup.size <= maxInSetRows) {
          val row = iter.next()
          if (!row.isNullAt(0)) {
            val v: Any = dataType match {
              case IntegerType if isLongHr => row.getLong(0).toInt
              case ShortType if isLongHr   => row.getLong(0).toShort
              case DateType if isLongHr    => row.getLong(0).toInt
              case _                       => readTypedKey(row, dataType)
            }
            if (v != null) dedup += v
          }
        }
        if (dedup.size > maxInSetRows) None else Some(Right(dedup.toArray))
      case _ =>
        extractFromCollectedRows(stage, dataType, maxInSetRows)
    }
  }

  def extractIntegralKeys(
      stage: BroadcastQueryStageExec,
      keyTypeIsLong: Boolean,
      maxRows: Long
  ): Option[Either[Boolean, Array[Long]]] = {
    if (!stage.isMaterialized) return None
    val bc = Try(stage.broadcast.executeBroadcast[Any]()).getOrElse(return None)
    bc.value match {
      case EmptyHashedRelation =>
        Some(Left(true))
      case hr: HashedRelation =>
        val ro = hr.asReadOnlyCopy()
        val buf = scala.collection.mutable.ArrayBuilder.make[Long]
        var count = 0L
        val readAsLong = keyTypeIsLong || hr.isInstanceOf[LongHashedRelation]
        val iter = ro.keys()
        while (iter.hasNext && count <= maxRows) {
          val row = iter.next()
          if (!row.isNullAt(0)) {
            buf += (if (readAsLong) row.getLong(0) else row.getInt(0).toLong)
            count += 1
          }
        }
        if (count > maxRows) None else Some(Right(buf.result()))
      case _ => None
    }
  }
}
