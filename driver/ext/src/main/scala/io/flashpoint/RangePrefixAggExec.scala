package io.flashpoint

import io.flashpoint.liquid.{FlashpointNativeBridge, FlashpointNativeLoader}
import java.nio.{ByteBuffer, ByteOrder}
import java.util.LinkedHashMap
import java.util.concurrent.atomic.AtomicLong
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeSet, Expression, GenericInternalRow, JoinedRow, UnsafeProjection}
import org.apache.spark.sql.catalyst.plans.logical.{BinaryNode, LogicalPlan}
import org.apache.spark.sql.execution.{BinaryExecNode, SparkPlan, SparkStrategy}
import org.apache.spark.sql.execution.metric.SQLMetrics
import org.apache.spark.sql.types.{DataType, DoubleType, IntegerType, LongType}
import scala.collection.mutable.ArrayBuffer

/** Logical operator emitted by EagerRangeAggRule replacing Join(preAgg, buildPlan) with
 *  zero-explode FIRAS Prefix-Sum + Disjoint Sparse Table range aggregation.
 */
case class RangePrefixJoin(
    left: LogicalPlan,
    right: LogicalPlan,
    streamTs: Attribute,
    lowExpr: Expression,
    highExpr: Expression,
    loInc: Boolean,
    hiInc: Boolean,
    metricKinds: Seq[Byte]
) extends BinaryNode {
  override def output: Seq[Attribute] = left.output ++ right.output
  override def references: AttributeSet = AttributeSet(streamTs) ++ lowExpr.references ++ highExpr.references
  override protected def withNewChildrenInternal(newLeft: LogicalPlan, newRight: LogicalPlan): RangePrefixJoin =
    copy(left = newLeft, right = newRight)
}

object RangePrefixKinds {
  val SumI64: Byte = 0
  val SumF64: Byte = 1
  val MinI64: Byte = 2
  val MaxI64: Byte = 3
  val MinF64: Byte = 4
  val MaxF64: Byte = 5
}

/** Pre-built broadcastable sorted timestamp + metric columns for RangePrefixAggExec. */
final case class PrefixBroadcastPayload(
    payloadId: Long,
    ts: Array[Long],
    kinds: Array[Byte],
    nullMasks: Array[Array[Byte]],
    vals: Array[Array[Long]],
    flags: Byte
) extends Serializable

object RangePrefixKernel {
  private val bitsPerByte = 8
  private val winBatchSize = 65536
  private val maxCachedHandles = 8
  private val nextPayloadId = new AtomicLong(1L)

  private val handleCacheLock = new AnyRef
  private val handleCache = new LinkedHashMap[java.lang.Long, java.lang.Long](16, 0.75f, true)

  private def getOrBuildHandle(br: FlashpointNativeBridge, p: PrefixBroadcastPayload): Long = {
    val key = java.lang.Long.valueOf(p.payloadId)
    handleCacheLock.synchronized {
      val existing = handleCache.get(key)
      if (existing != null) return existing.longValue()
    }
    val built = br.buildPrefixIndex(encodeIndexWire(p))
    var evictedHandle = 0L
    handleCacheLock.synchronized {
      val existing = handleCache.get(key)
      if (existing != null) {
        evictedHandle = built
        return existing.longValue()
      }
      handleCache.put(key, java.lang.Long.valueOf(built))
      if (handleCache.size() > maxCachedHandles) {
        val it = handleCache.entrySet().iterator()
        if (it.hasNext) {
          evictedHandle = it.next().getValue.longValue()
          it.remove()
        }
      }
    }
    if (evictedHandle != 0L) br.freePrefixIndex(evictedHandle)
    built
  }

  def buildChunkedPayloads(
      rows: Array[InternalRow],
      metricTypes: Array[DataType],
      kinds: Array[Byte],
      loInc: Boolean,
      hiInc: Boolean,
      maxTsPerChunk: Int
  ): Array[PrefixBroadcastPayload] = {
    val valid = rows.filterNot(_.isNullAt(0)).sortBy(_.getLong(0))
    if (valid.isEmpty) return Array.empty
    val cap = math.max(1, maxTsPerChunk)
    val chunks = ArrayBuffer[PrefixBroadcastPayload]()
    var start = 0
    while (start < valid.length) {
      val end = math.min(valid.length, start + cap)
      chunks += buildOnePayload(valid, start, end, metricTypes, kinds, loInc, hiInc)
      start = end
    }
    chunks.toArray
  }

  private def buildOnePayload(
      valid: Array[InternalRow],
      start: Int,
      end: Int,
      metricTypes: Array[DataType],
      kinds: Array[Byte],
      loInc: Boolean,
      hiInc: Boolean
  ): PrefixBroadcastPayload = {
    val n = end - start
    val ts = new Array[Long](n)
    val nm = kinds.length
    val bmLen = (n + bitsPerByte - 1) / bitsPerByte
    val nullMasks = Array.fill[Array[Byte]](nm)(new Array[Byte](bmLen))
    val vals = Array.fill[Array[Long]](nm)(new Array[Long](n))
    var i = 0
    while (i < n) {
      val r = valid(start + i)
      ts(i) = r.getLong(0)
      var m = 0
      while (m < nm) {
        val colIdx = m + 1
        if (r.isNullAt(colIdx)) {
          nullMasks(m)(i / bitsPerByte) = (nullMasks(m)(i / bitsPerByte) | (1 << (i % bitsPerByte))).toByte
        } else {
          vals(m)(i) = metricTypes(m) match {
            case LongType    => r.getLong(colIdx)
            case IntegerType => r.getInt(colIdx).toLong
            case DoubleType  => java.lang.Double.doubleToRawLongBits(r.getDouble(colIdx))
            case other       => throw new IllegalStateException(s"unsupported metric type $other")
          }
        }
        m += 1
      }
      i += 1
    }
    val flags = ((if (loInc) 1 else 0) | (if (hiInc) 2 else 0)).toByte
    PrefixBroadcastPayload(nextPayloadId.getAndIncrement(), ts, kinds, nullMasks, vals, flags)
  }

  private def encodeIndexWire(p: PrefixBroadcastPayload): Array[Byte] = {
    val nTs = p.ts.length
    val nm = p.kinds.length
    val bmTs = (nTs + bitsPerByte - 1) / bitsPerByte
    val total = 9 + nTs * 8 + nm * (1 + bmTs + nTs * 8)
    val bb = ByteBuffer.allocate(total).order(ByteOrder.LITTLE_ENDIAN)
    bb.putInt(nTs).putInt(nm).put(p.flags)
    var i = 0
    while (i < nTs) { bb.putLong(p.ts(i)); i += 1 }
    var m = 0
    while (m < nm) {
      bb.put(p.kinds(m))
      bb.put(p.nullMasks(m))
      var j = 0
      while (j < nTs) { bb.putLong(p.vals(m)(j)); j += 1 }
      m += 1
    }
    bb.array()
  }

  private def encodeWindowWire(wLo: Array[Long], wHi: Array[Long], wValid: Array[Byte], nWins: Int): Array[Byte] = {
    val bmWin = (nWins + bitsPerByte - 1) / bitsPerByte
    val bb = ByteBuffer.allocate(4 + nWins * 16 + bmWin).order(ByteOrder.LITTLE_ENDIAN)
    bb.putInt(nWins)
    var i = 0
    while (i < nWins) { bb.putLong(wLo(i)); i += 1 }
    i = 0
    while (i < nWins) { bb.putLong(wHi(i)); i += 1 }
    bb.put(wValid)
    bb.array()
  }

  private def bitSet(bm: Array[Byte], i: Int): Boolean =
    (bm(i / bitsPerByte) & (1 << (i % bitsPerByte))) != 0

  private def lowerBound(ts: Array[Long], target: Long, inc: Boolean): Int = {
    var lo = 0
    var hi = ts.length
    while (lo < hi) {
      val mid = (lo + hi) >>> 1
      val goRight = if (inc) ts(mid) < target else ts(mid) <= target
      if (goRight) lo = mid + 1 else hi = mid
    }
    lo
  }

  private def upperBound(ts: Array[Long], target: Long, inc: Boolean): Int = {
    var lo = 0
    var hi = ts.length
    while (lo < hi) {
      val mid = (lo + hi) >>> 1
      val goRight = if (inc) ts(mid) <= target else ts(mid) < target
      if (goRight) lo = mid + 1 else hi = mid
    }
    lo
  }

  /** Pure-JVM fallback matching Rust's NaN/Inf-guarded PrefixIndex byte-for-byte if libflashpoint_native is absent. */
  private def evalFallback(p: PrefixBroadcastPayload, wLo: Array[Long], wHi: Array[Long], wValid: Array[Byte], nWins: Int): Array[Byte] = {
    val n = p.ts.length
    val nm = p.kinds.length
    val pNn = Array.fill[Array[Long]](nm)(new Array[Long](n + 1))
    val pSumI = new Array[Array[Long]](nm)
    val pSumF = new Array[Array[Double]](nm)
    val pNfF = new Array[Array[Int]](nm)
    val stI = new Array[Array[Array[Long]]](nm)
    val stF = new Array[Array[Array[Double]]](nm)
    val levels = if (n == 0) 1 else (32 - Integer.numberOfLeadingZeros(n))

    var m = 0
    while (m < nm) {
      val nulls = p.nullMasks(m)
      val vs = p.vals(m)
      var i = 0
      while (i < n) { pNn(m)(i + 1) = pNn(m)(i) + (if (bitSet(nulls, i)) 0L else 1L); i += 1 }
      p.kinds(m) match {
        case RangePrefixKinds.SumI64 =>
          val ps = new Array[Long](n + 1)
          i = 0; while (i < n) { ps(i + 1) = ps(i) + (if (bitSet(nulls, i)) 0L else vs(i)); i += 1 }
          pSumI(m) = ps
        case RangePrefixKinds.SumF64 =>
          val ps = new Array[Double](n + 1)
          val nf = new Array[Int](n + 1)
          i = 0
          while (i < n) {
            if (bitSet(nulls, i)) { ps(i + 1) = ps(i); nf(i + 1) = nf(i) }
            else {
              val d = java.lang.Double.longBitsToDouble(vs(i))
              if (java.lang.Double.isFinite(d)) { ps(i + 1) = ps(i) + d; nf(i + 1) = nf(i) }
              else { ps(i + 1) = ps(i); nf(i + 1) = nf(i) + 1 }
            }
            i += 1
          }
          pSumF(m) = ps; pNfF(m) = nf
        case RangePrefixKinds.MinI64 | RangePrefixKinds.MaxI64 =>
          val mx = p.kinds(m) == RangePrefixKinds.MaxI64
          val sent = if (mx) Long.MinValue else Long.MaxValue
          val st = Array.fill[Array[Long]](levels)(Array.fill[Long](n)(sent))
          i = 0; while (i < n) { if (!bitSet(nulls, i)) st(0)(i) = vs(i); i += 1 }
          var k = 1
          while (k < levels) {
            val half = 1 << (k - 1); val lim = n - (1 << k)
            i = 0; while (i <= lim) { val a = st(k - 1)(i); val b = st(k - 1)(i + half); st(k)(i) = if (mx) math.max(a, b) else math.min(a, b); i += 1 }
            k += 1
          }
          stI(m) = st
        case RangePrefixKinds.MinF64 | RangePrefixKinds.MaxF64 =>
          val mx = p.kinds(m) == RangePrefixKinds.MaxF64
          val sent = if (mx) Double.NegativeInfinity else Double.PositiveInfinity
          val st = Array.fill[Array[Double]](levels)(Array.fill[Double](n)(sent))
          i = 0; while (i < n) { if (!bitSet(nulls, i)) st(0)(i) = java.lang.Double.longBitsToDouble(vs(i)); i += 1 }
          var k = 1
          while (k < levels) {
            val half = 1 << (k - 1); val lim = n - (1 << k)
            i = 0; while (i <= lim) { val a = st(k - 1)(i); val b = st(k - 1)(i + half); st(k)(i) = if (mx) math.max(a, b) else math.min(a, b); i += 1 }
            k += 1
          }
          stF(m) = st
      }
      m += 1
    }

    val loInc = (p.flags & 1) != 0
    val hiInc = (p.flags & 2) != 0
    val rowBytes = 4 + nm * 9
    val bb = ByteBuffer.allocate(4 + nWins * rowBytes).order(ByteOrder.LITTLE_ENDIAN)
    bb.putInt(0)
    var matched = 0
    var wi = 0
    while (wi < nWins) {
      if (bitSet(wValid, wi)) {
        val l = lowerBound(p.ts, wLo(wi), loInc)
        val r = upperBound(p.ts, wHi(wi), hiInc)
        if (r > l) {
          matched += 1
          bb.putInt(wi)
          m = 0
          while (m < nm) {
            if (pNn(m)(r) == pNn(m)(l)) {
              bb.put(1.toByte).putLong(0L)
            } else {
              bb.put(0.toByte)
              p.kinds(m) match {
                case RangePrefixKinds.SumI64 => bb.putLong(pSumI(m)(r) - pSumI(m)(l))
                case RangePrefixKinds.SumF64 =>
                  val d = if (pNfF(m)(r) == pNfF(m)(l)) pSumF(m)(r) - pSumF(m)(l) else {
                    var acc = 0.0; var j = l
                    while (j < r) { if (!bitSet(p.nullMasks(m), j)) acc += java.lang.Double.longBitsToDouble(p.vals(m)(j)); j += 1 }
                    acc
                  }
                  bb.putLong(java.lang.Double.doubleToRawLongBits(d))
                case RangePrefixKinds.MinI64 | RangePrefixKinds.MaxI64 =>
                  val k = 31 - Integer.numberOfLeadingZeros(r - l)
                  val a = stI(m)(k)(l); val b = stI(m)(k)(r - (1 << k))
                  bb.putLong(if (p.kinds(m) == RangePrefixKinds.MaxI64) math.max(a, b) else math.min(a, b))
                case RangePrefixKinds.MinF64 | RangePrefixKinds.MaxF64 =>
                  val k = 31 - Integer.numberOfLeadingZeros(r - l)
                  val a = stF(m)(k)(l); val b = stF(m)(k)(r - (1 << k))
                  bb.putLong(java.lang.Double.doubleToRawLongBits(if (p.kinds(m) == RangePrefixKinds.MaxF64) math.max(a, b) else math.min(a, b)))
              }
            }
            m += 1
          }
        }
      }
      wi += 1
    }
    bb.putInt(0, matched)
    val used = bb.position()
    val res = new Array[Byte](used)
    System.arraycopy(bb.array(), 0, res, 0, used)
    res
  }

  def evalPartition(
      payloads: Array[PrefixBroadcastPayload],
      buildIter: Iterator[InternalRow],
      lowExpr: Expression,
      highExpr: Expression,
      buildOutput: Seq[Attribute],
      metricTypes: Array[DataType]
  ): Iterator[InternalRow] = {
    if (payloads.isEmpty) return Iterator.empty
    val boundProj = UnsafeProjection.create(Seq(lowExpr, highExpr), buildOutput)
    val nm = metricTypes.length
    val bridgeOpt = FlashpointNativeLoader.tryBridge()
    val handles = bridgeOpt.map(br => payloads.map(getOrBuildHandle(br, _)))

    new Iterator[InternalRow] {
      private val outBuf = new ArrayBuffer[InternalRow]()
      private var outIdx = 0

      private def refill(): Unit = {
        outBuf.clear()
        outIdx = 0
        val winRows = new ArrayBuffer[InternalRow]()
        val wLo = new ArrayBuffer[Long]()
        val wHi = new ArrayBuffer[Long]()
        while (buildIter.hasNext && winRows.size < winBatchSize) {
          val row = buildIter.next().copy()
          val b = boundProj(row)
          winRows += row
          if (b.isNullAt(0) || b.isNullAt(1)) { wLo += Long.MaxValue; wHi += Long.MinValue }
          else { wLo += b.getLong(0); wHi += b.getLong(1) }
        }
        val nWins = winRows.size
        if (nWins == 0) return
        val bmWin = new Array[Byte]((nWins + bitsPerByte - 1) / bitsPerByte)
        val loArr = new Array[Long](nWins)
        val hiArr = new Array[Long](nWins)
        var i = 0
        while (i < nWins) {
          loArr(i) = wLo(i); hiArr(i) = wHi(i)
          if (loArr(i) <= hiArr(i)) bmWin(i / bitsPerByte) = (bmWin(i / bitsPerByte) | (1 << (i % bitsPerByte))).toByte
          i += 1
        }
        val winWire = if (bridgeOpt.isDefined) encodeWindowWire(loArr, hiArr, bmWin, nWins) else null
        var ci = 0
        while (ci < payloads.length) {
          val respBytes = bridgeOpt match {
            case Some(br) => br.queryPrefixIndex(handles.get(ci), winWire)
            case None     => evalFallback(payloads(ci), loArr, hiArr, bmWin, nWins)
          }
          val bb = ByteBuffer.wrap(respBytes).order(ByteOrder.LITTLE_ENDIAN)
          val matched = bb.getInt()
          var k = 0
          while (k < matched) {
            val wi = bb.getInt()
            val leftVals = new Array[Any](nm + 1)
            leftVals(0) = null
            var m = 0
            while (m < nm) {
              val isNull = bb.get() != 0
              val raw = bb.getLong()
              leftVals(m + 1) = if (isNull) null else metricTypes(m) match {
                case LongType    => raw
                case IntegerType => raw.toInt
                case DoubleType  => java.lang.Double.longBitsToDouble(raw)
                case other       => throw new IllegalStateException(s"unsupported metric type $other")
              }
              m += 1
            }
            outBuf += new JoinedRow(new GenericInternalRow(leftVals), winRows(wi))
            k += 1
          }
          ci += 1
        }
      }

      override def hasNext: Boolean = {
        while (outIdx >= outBuf.size && buildIter.hasNext) refill()
        outIdx < outBuf.size
      }

      override def next(): InternalRow = {
        val r = outBuf(outIdx)
        outIdx += 1
        r
      }
    }
  }
}

/** Physical Spark 4.0.2 operator executing FIRAS Prefix-Sum + Disjoint Sparse Table range
 *  aggregation via cached Rust JNI handle (0 exploded rows, O(K log K + M log K), bounded OOM chunks).
 */
case class RangePrefixAggExec(
    left: SparkPlan,
    right: SparkPlan,
    streamTs: Attribute,
    lowExpr: Expression,
    highExpr: Expression,
    loInc: Boolean,
    hiInc: Boolean,
    metricKinds: Seq[Byte]
) extends BinaryExecNode {

  override lazy val metrics = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
    "distinctTimestamps" -> SQLMetrics.createMetric(sparkContext, "distinct stream timestamps")
  )

  override def output: Seq[Attribute] = left.output ++ right.output

  override protected def doExecute(): RDD[InternalRow] = {
    val numOut = longMetric("numOutputRows")
    val distTs = longMetric("distinctTimestamps")
    val maxTs = session.conf.get("spark.flashpoint.rangePrefixMaxTimestamps", "2000000").toInt
    val preAggRows = left.executeCollect()
    val metricTypes = left.output.drop(1).map(_.dataType).toArray
    val payloads = RangePrefixKernel.buildChunkedPayloads(preAggRows, metricTypes, metricKinds.toArray, loInc, hiInc, maxTs)
    distTs.set(payloads.map(_.ts.length.toLong).sum)
    val bcPayloads = sparkContext.broadcast(payloads)
    val loE = lowExpr
    val hiE = highExpr
    val buildOut = right.output
    right.execute().mapPartitions { iter =>
      val outIter = RangePrefixKernel.evalPartition(bcPayloads.value, iter, loE, hiE, buildOut, metricTypes)
      outIter.map { r => numOut += 1; r }
    }
  }

  override protected def withNewChildrenInternal(newLeft: SparkPlan, newRight: SparkPlan): RangePrefixAggExec =
    copy(left = newLeft, right = newRight)
}

case class RangePrefixAggStrategy(spark: SparkSession) extends SparkStrategy {
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case RangePrefixJoin(left, right, ts, lo, hi, loInc, hiInc, kinds) =>
      Seq(RangePrefixAggExec(planLater(left), planLater(right), ts, lo, hi, loInc, hiInc, kinds))
    case _ => Nil
  }
}
