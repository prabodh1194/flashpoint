package org.apache.spark.sql.execution.joins

import org.apache.spark.sql.execution.adaptive.BroadcastQueryStageExec

object BroadcastKeyExtractor {
  def extractIntegralKeys(
      stage: BroadcastQueryStageExec,
      keyTypeIsLong: Boolean,
      maxRows: Long
  ): Option[Either[Boolean, Array[Long]]] = {
    if (!stage.isMaterialized) return None
    val bc = stage.broadcast.executeBroadcast[Any]()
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
