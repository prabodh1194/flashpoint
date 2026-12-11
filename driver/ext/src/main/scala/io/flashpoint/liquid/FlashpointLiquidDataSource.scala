package io.flashpoint.liquid

import java.io.File
import java.nio.{ByteBuffer, ByteOrder}
import java.sql.Timestamp
import java.time.{Instant, LocalDateTime, ZoneOffset}
import java.util
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.catalog.{SupportsRead, Table, TableCapability, TableProvider}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.connector.read.{Batch, InputPartition, PartitionReader, PartitionReaderFactory, Scan, ScanBuilder, SupportsPushDownFilters, SupportsPushDownRequiredColumns}
import org.apache.spark.sql.execution.vectorized.{Dictionary, OnHeapColumnVector}
import org.apache.spark.sql.sources.{DataSourceRegister, EqualTo, Filter, GreaterThan, GreaterThanOrEqual, LessThan, LessThanOrEqual}
import org.apache.spark.sql.types.{DataType, DoubleType, IntegerType, LongType, StringType, StructType, TimestampNTZType, TimestampType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.sql.vectorized.{ColumnVector, ColumnarBatch}
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

/** Streaming JNI bridge class (16K-row cursor + catch_unwind in Rust). */
final class FlashpointNativeBridge {
  @native def openScan(
      path: String,
      cols: Array[String],
      filterCol: String,
      hasMin: Boolean,
      minVal: Long,
      hasMax: Boolean,
      maxVal: Long,
      liquidDir: String
  ): Long

  @native def nextBatch(handle: Long): Array[Byte]

  @native def closeScan(handle: Long): Unit

  @native def evalRangePrefixAgg(req: Array[Byte]): Array[Byte]
}

object FlashpointNativeLoader {
  @volatile private var loaded = false
  private val instance = new FlashpointNativeBridge()

  def tryBridge(): Option[FlashpointNativeBridge] =
    scala.util.Try(bridge("")).toOption

  def bridge(explicitPath: String): FlashpointNativeBridge = {
    if (!loaded) {
      synchronized {
        if (!loaded) {
          val libPath = if (explicitPath != null && explicitPath.nonEmpty) {
            explicitPath
          } else {
            Option(System.getProperty("flashpoint.native.lib"))
              .orElse(Option(System.getenv("FLASHPOINT_NATIVE_LIB")))
              .getOrElse("")
          }
          if (libPath.nonEmpty && new File(libPath).isFile) System.load(libPath)
          else System.loadLibrary("flashpoint_native")
          loaded = true
        }
      }
    }
    instance
  }
}

/** Zero-copy UTF-8 dictionary backed by a contiguous Rust byte slab + offset table. */
final class FlashpointUtf8Dictionary(offsets: Array[Int], blob: Array[Byte]) extends Dictionary {
  override def decodeToInt(id: Int): Int = throw new UnsupportedOperationException("utf8 dict")
  override def decodeToLong(id: Int): Long = throw new UnsupportedOperationException("utf8 dict")
  override def decodeToFloat(id: Int): Float = throw new UnsupportedOperationException("utf8 dict")
  override def decodeToDouble(id: Int): Double = throw new UnsupportedOperationException("utf8 dict")
  override def decodeToBinary(id: Int): Array[Byte] = {
    val start = offsets(id)
    val end = offsets(id + 1)
    java.util.Arrays.copyOfRange(blob, start, end)
  }
}

final case class LiquidPartition(
    filePath: String,
    colNames: Array[String],
    colTypes: Array[DataType],
    filterCol: String,
    hasMin: Boolean,
    minVal: Long,
    hasMax: Boolean,
    maxVal: Long,
    nativeLibPath: String,
    liquidDir: String
) extends InputPartition

final class FlashpointLiquidDataSource extends TableProvider with DataSourceRegister {
  override def shortName(): String = "flashpoint-liquid"

  override def inferSchema(options: CaseInsensitiveStringMap): StructType = {
    val path = requirePath(options)
    val spark = SparkSession.active
    spark.read.parquet(path).schema
  }

  override def getTable(
      schema: StructType,
      partitioning: Array[Transform],
      properties: util.Map[String, String]
  ): Table = {
    val opts = new CaseInsensitiveStringMap(properties)
    val path = requirePath(opts)
    val libPath = Option(opts.get("nativeLibPath")).getOrElse("")
    val liqDir = Option(opts.get("liquidCacheDir")).getOrElse("")
    new FlashpointLiquidTable(path, schema, libPath, liqDir)
  }

  private def requirePath(options: CaseInsensitiveStringMap): String = {
    val p = Option(options.get("path")).filter(_.nonEmpty).getOrElse(
      throw new IllegalArgumentException("flashpoint-liquid requires .option(\"path\", ...) or .load(path)")
    )
    p
  }
}

final class FlashpointLiquidTable(
    path: String,
    schema: StructType,
    nativeLibPath: String,
    liquidDir: String
) extends Table with SupportsRead {
  override def name(): String = s"flashpoint-liquid($path)"
  override def schema(): StructType = schema
  override def capabilities(): util.Set[TableCapability] =
    util.Collections.singleton(TableCapability.BATCH_READ)

  override def newScanBuilder(options: CaseInsensitiveStringMap): ScanBuilder = {
    val effectiveLib = Option(options.get("nativeLibPath")).filter(_.nonEmpty).getOrElse(nativeLibPath)
    val effectiveLiq = Option(options.get("liquidCacheDir")).filter(_.nonEmpty).getOrElse(liquidDir)
    new FlashpointLiquidScanBuilder(path, schema, effectiveLib, effectiveLiq)
  }
}

final class FlashpointLiquidScanBuilder(
    path: String,
    tableSchema: StructType,
    nativeLibPath: String,
    liquidDir: String
) extends ScanBuilder
    with SupportsPushDownFilters
    with SupportsPushDownRequiredColumns {

  private var required: StructType = tableSchema
  private var pushed: Array[Filter] = Array.empty
  private var filterCol: String = ""
  private var hasMin: Boolean = false
  private var minVal: Long = Long.MinValue
  private var hasMax: Boolean = false
  private var maxVal: Long = Long.MaxValue

  override def pruneColumns(requiredSchema: StructType): Unit = {
    required = requiredSchema
  }

  private def toLongBound(v: Any, dt: DataType): Option[Long] = (v, dt) match {
    case (n: java.lang.Long, LongType)         => Some(n.longValue())
    case (n: java.lang.Integer, LongType)      => Some(n.longValue())
    case (n: java.lang.Integer, IntegerType)   => Some(n.longValue())
    case (ts: Timestamp, TimestampType)        =>
      val ins = ts.toInstant
      Some(ins.getEpochSecond * 1000000L + ins.getNano / 1000L)
    case (ins: Instant, TimestampType)         => Some(ins.getEpochSecond * 1000000L + ins.getNano / 1000L)
    case (ldt: LocalDateTime, TimestampNTZType) =>
      val ins = ldt.toInstant(ZoneOffset.UTC)
      Some(ins.getEpochSecond * 1000000L + ins.getNano / 1000L)
    case (n: java.lang.Long, TimestampType | TimestampNTZType) => Some(n.longValue())
    case _ => None
  }

  private def tryConsumeFilter(f: Filter): Boolean = {
    def bind(attr: String, v: Any, isLo: Boolean, isHi: Boolean, delta: Long): Boolean = {
      val idx = tableSchema.fieldIndex(attr)
      val dt = tableSchema(idx).dataType
      if (filterCol.nonEmpty && filterCol != attr) return false
      toLongBound(v, dt) match {
        case Some(b) =>
          if (isLo && delta > 0L && b > Long.MaxValue - delta) return false
          if (isHi && delta > 0L && b < Long.MinValue + delta) return false
          filterCol = attr
          if (isLo) {
            minVal = if (hasMin) math.max(minVal, b + delta) else (b + delta)
            hasMin = true
          }
          if (isHi) {
            maxVal = if (hasMax) math.min(maxVal, b - delta) else (b - delta)
            hasMax = true
          }
          true
        case None => false
      }
    }
    f match {
      case GreaterThanOrEqual(a, v) if tableSchema.fieldNames.contains(a) => bind(a, v, isLo = true, isHi = false, 0L)
      case GreaterThan(a, v) if tableSchema.fieldNames.contains(a)        => bind(a, v, isLo = true, isHi = false, 1L)
      case LessThanOrEqual(a, v) if tableSchema.fieldNames.contains(a)    => bind(a, v, isLo = false, isHi = true, 0L)
      case LessThan(a, v) if tableSchema.fieldNames.contains(a)           => bind(a, v, isLo = false, isHi = true, 1L)
      case EqualTo(a, v) if tableSchema.fieldNames.contains(a)            => bind(a, v, isLo = true, isHi = true, 0L)
      case _                                                              => false
    }
  }

  override def pushFilters(filters: Array[Filter]): Array[Filter] = {
    val kept = ArrayBuffer[Filter]()
    val remaining = ArrayBuffer[Filter]()
    filters.foreach { f =>
      if (tryConsumeFilter(f)) kept += f
      remaining += f
    }
    pushed = kept.toArray
    // Return all filters as post-scan guards too for 100% Spark SQL semantic safety.
    remaining.toArray
  }

  override def pushedFilters(): Array[Filter] = pushed

  override def build(): Scan =
    new FlashpointLiquidScan(path, required, filterCol, hasMin, minVal, hasMax, maxVal, nativeLibPath, liquidDir)
}

final class FlashpointLiquidScan(
    path: String,
    required: StructType,
    filterCol: String,
    hasMin: Boolean,
    minVal: Long,
    hasMax: Boolean,
    maxVal: Long,
    nativeLibPath: String,
    liquidDir: String
) extends Scan with Batch {

  override def readSchema(): StructType = required
  override def toBatch: Batch = this

  private def resolveParquetFiles(): Array[String] = {
    if (path.startsWith("gs://") || path.startsWith("s3://") || path.startsWith("s3a://")) {
      throw new IllegalArgumentException(s"flashpoint-liquid requires local/NVMe POSIX paths; got remote URI: $path")
    }
    val clean = path.stripPrefix("file://")
    val f = new File(clean)
    if (f.isFile) return Array(f.getAbsolutePath)
    if (f.isDirectory) {
      return f.listFiles()
        .filter(c => c.isFile && c.getName.endsWith(".parquet"))
        .map(_.getAbsolutePath)
        .sorted
    }
    val spark = SparkSession.active
    val hconf = spark.sessionState.newHadoopConf()
    val hp = new Path(path)
    val fs = hp.getFileSystem(hconf)
    fs.listStatus(hp)
      .filter(st => st.isFile && st.getPath.getName.endsWith(".parquet"))
      .map(st => st.getPath.toUri.getPath)
      .sorted
  }

  override def planInputPartitions(): Array[InputPartition] = {
    val files = resolveParquetFiles()
    val cols = required.fieldNames
    val types = required.fields.map(_.dataType)
    files.map { fp =>
      LiquidPartition(fp, cols, types, filterCol, hasMin, minVal, hasMax, maxVal, nativeLibPath, liquidDir)
    }
  }

  override def createReaderFactory(): PartitionReaderFactory = new FlashpointLiquidReaderFactory()
}

final class FlashpointLiquidReaderFactory extends PartitionReaderFactory {
  override def supportColumnarReads(partition: InputPartition): Boolean = true

  override def createReader(partition: InputPartition): PartitionReader[InternalRow] =
    throw new UnsupportedOperationException("FlashpointLiquidDataSource uses columnar reads")

  override def createColumnarReader(partition: InputPartition): PartitionReader[ColumnarBatch] =
    new FlashpointLiquidColumnarReader(partition.asInstanceOf[LiquidPartition])
}

final class FlashpointLiquidColumnarReader(p: LiquidPartition) extends PartitionReader[ColumnarBatch] {
  private val TAG_I64: Byte = 0
  private val TAG_F64: Byte = 1
  private val TAG_DICT_UTF8: Byte = 3

  private var opened: Boolean = false
  private var eof: Boolean = false
  private var handle: Long = 0L
  private var currentBatch: ColumnarBatch = _

  private def applyNulls(bb: ByteBuffer, vec: OnHeapColumnVector, n: Int): Unit = {
    val nullCnt = bb.getInt()
    if (nullCnt > 0) {
      val nBytes = (n + 7) / 8
      val bits = new Array[Byte](nBytes)
      bb.get(bits)
      var i = 0
      while (i < n) {
        if ((bits(i >>> 3) & (1 << (i & 7))) != 0) vec.putNull(i)
        i += 1
      }
    }
  }

  private def decodeColumn(bb: ByteBuffer, dt: DataType, n: Int): ColumnVector = {
    val tag = bb.get()
    val vec = new OnHeapColumnVector(n, dt)
    applyNulls(bb, vec, n)
    tag match {
      case TAG_I64 =>
        val vals = new Array[Long](n)
        bb.asLongBuffer().get(vals)
        bb.position(bb.position() + n * 8)
        dt match {
          case IntegerType =>
            val ints = new Array[Int](n)
            var i = 0
            while (i < n) { ints(i) = vals(i).toInt; i += 1 }
            vec.putInts(0, n, ints, 0)
          case _ =>
            vec.putLongs(0, n, vals, 0)
        }
      case TAG_F64 =>
        val vals = new Array[Double](n)
        bb.asDoubleBuffer().get(vals)
        bb.position(bb.position() + n * 8)
        vec.putDoubles(0, n, vals, 0)
      case TAG_DICT_UTF8 =>
        val dictLen = bb.getInt()
        val offs = new Array[Int](dictLen + 1)
        bb.asIntBuffer().get(offs)
        bb.position(bb.position() + (dictLen + 1) * 4)
        val blobLen = offs(dictLen)
        val blob = new Array[Byte](blobLen)
        bb.get(blob)
        val ids = new Array[Int](n)
        bb.asIntBuffer().get(ids)
        bb.position(bb.position() + n * 4)
        vec.setDictionary(new FlashpointUtf8Dictionary(offs, blob))
        val idVec = vec.reserveDictionaryIds(n)
        idVec.putInts(0, n, ids, 0)
      case other =>
        throw new IllegalStateException(s"Unsupported Flashpoint wire tag=$other for dt=$dt")
    }
    vec
  }

  override def next(): Boolean = {
    if (eof) return false
    if (currentBatch != null) {
      currentBatch.close()
      currentBatch = null
    }
    val bridge = FlashpointNativeLoader.bridge(p.nativeLibPath)
    if (!opened) {
      opened = true
      handle = bridge.openScan(
        p.filePath, p.colNames, p.filterCol, p.hasMin, p.minVal, p.hasMax, p.maxVal, p.liquidDir
      )
      if (handle == 0L) {
        eof = true
        return false
      }
    }
    val wire = bridge.nextBatch(handle)
    if (wire == null || wire.length < 8) {
      eof = true
      return false
    }
    val bb = ByteBuffer.wrap(wire).order(ByteOrder.LITTLE_ENDIAN)
    val numRows = bb.getInt()
    val numCols = bb.getInt()
    if (numRows <= 0) {
      eof = true
      return false
    }
    val cols = new Array[ColumnVector](numCols)
    var c = 0
    while (c < numCols) {
      cols(c) = decodeColumn(bb, p.colTypes(c), numRows)
      c += 1
    }
    currentBatch = new ColumnarBatch(cols, numRows)
    true
  }

  override def get(): ColumnarBatch = currentBatch

  override def close(): Unit = {
    if (currentBatch != null) {
      currentBatch.close()
      currentBatch = null
    }
    if (handle != 0L) {
      val h = handle
      handle = 0L
      FlashpointNativeLoader.bridge(p.nativeLibPath).closeScan(h)
    }
  }
}
