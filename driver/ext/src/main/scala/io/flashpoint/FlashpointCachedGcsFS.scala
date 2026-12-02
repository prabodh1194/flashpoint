package io.flashpoint

import java.io.{EOFException, File, FileOutputStream, IOException}
import java.net.URI
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, StandardCopyOption}
import java.security.MessageDigest
import java.util.Comparator
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{ByteBufferReadable, FSDataInputStream, FSInputStream, FileStatus, FileSystem, FilterFileSystem, Path}
import scala.util.Try

object LocalBlockCache {
  private val inFlightLocks = new ConcurrentHashMap[String, Object]()
  private val initializedDirs = new ConcurrentHashMap[String, AtomicLong]()

  def fileKey(path: String, len: Long, mtime: Long): String = {
    val md = MessageDigest.getInstance("SHA-256")
    val bytes = md.digest(s"$path|$len|$mtime".getBytes(StandardCharsets.UTF_8))
    bytes.take(16).map("%02x".format(_)).mkString
  }

  def lockFor(chunkKey: String): Object =
    inFlightLocks.computeIfAbsent(chunkKey, _ => new Object())

  def trackedSize(cacheRoot: File): AtomicLong =
    initializedDirs.computeIfAbsent(
      cacheRoot.getAbsolutePath,
      _ => {
        cacheRoot.mkdirs()
        val initial = Option(cacheRoot.listFiles()).map(_.filter(_.isFile).map(_.length()).sum).getOrElse(0L)
        new AtomicLong(initial)
      }
    )

  def evictIfNeeded(cacheRoot: File, totalBytes: AtomicLong, maxBytes: Long): Unit = synchronized {
    if (totalBytes.get() <= maxBytes) return
    val files = Option(cacheRoot.listFiles()).getOrElse(Array.empty[File]).filter(f => f.isFile && f.getName.endsWith(".blk"))
    java.util.Arrays.sort(files, Comparator.comparingLong[File](_.lastModified()))
    val targetBytes = (maxBytes * 0.85).toLong
    var idx = 0
    while (idx < files.length && totalBytes.get() > targetBytes) {
      val f = files(idx)
      val flen = f.length()
      if (f.delete()) {
        totalBytes.addAndGet(-flen)
      }
      idx += 1
    }
  }
}

final class CachedParquetInputStream(
    openRaw: () => FSDataInputStream,
    fileLen: Long,
    fileHash: String,
    cacheRoot: File,
    blockBytes: Int,
    maxCacheBytes: Long
) extends FSInputStream with ByteBufferReadable {

  private var pos: Long = 0L
  private var closed: Boolean = false
  @volatile private var rawStream: FSDataInputStream = _

  private def ensureRaw(): FSDataInputStream = {
    if (rawStream == null) {
      this.synchronized {
        if (rawStream == null) {
          rawStream = openRaw()
        }
      }
    }
    rawStream
  }

  private def chunkFile(blockIdx: Long): File =
    new File(cacheRoot, s"${fileHash}_$blockIdx.blk")

  private def readBlockFromCacheOrRemote(blockIdx: Long): Array[Byte] = {
    val blkFile = chunkFile(blockIdx)
    val startOffset = blockIdx * blockBytes.toLong
    val expectedLen = math.min(blockBytes.toLong, fileLen - startOffset).toInt
    if (expectedLen <= 0) return Array.emptyByteArray

    if (blkFile.isFile && blkFile.length() == expectedLen) {
      blkFile.setLastModified(System.currentTimeMillis())
      return Files.readAllBytes(blkFile.toPath)
    }

    val lock = LocalBlockCache.lockFor(s"${fileHash}_$blockIdx")
    lock.synchronized {
      if (blkFile.isFile && blkFile.length() == expectedLen) {
        return Files.readAllBytes(blkFile.toPath)
      }
      val buf = new Array[Byte](expectedLen)
      ensureRaw().readFully(startOffset, buf, 0, expectedLen)

      val tracked = LocalBlockCache.trackedSize(cacheRoot)
      LocalBlockCache.evictIfNeeded(cacheRoot, tracked, maxCacheBytes)

      Try {
        val tmp = new File(cacheRoot, s"${fileHash}_$blockIdx.tmp.${Thread.currentThread().getId}")
        val fos = new FileOutputStream(tmp)
        try {
          fos.write(buf)
        } finally {
          fos.close()
        }
        Files.move(tmp.toPath, blkFile.toPath, StandardCopyOption.REPLACE_EXISTING)
        tracked.addAndGet(expectedLen.toLong)
      }
      buf
    }
  }

  private def readCachedRange(position: Long, dst: Array[Byte], offset: Int, length: Int): Int = {
    if (closed) throw new IOException("Stream closed")
    if (length == 0) return 0
    if (position < 0) throw new EOFException("Negative seek offset")
    if (position >= fileLen) return -1

    val toRead = math.min(length.toLong, fileLen - position).toInt
    var remaining = toRead
    var curPos = position
    var dstOff = offset

    while (remaining > 0) {
      val blockIdx = curPos / blockBytes
      val inBlockOff = (curPos % blockBytes).toInt
      val block = readBlockFromCacheOrRemote(blockIdx)
      val avail = math.min(remaining, block.length - inBlockOff)
      if (avail <= 0) {
        remaining = 0
      } else {
        System.arraycopy(block, inBlockOff, dst, dstOff, avail)
        curPos += avail
        dstOff += avail
        remaining -= avail
      }
    }
    toRead - remaining
  }

  override def seek(desired: Long): Unit = {
    if (desired < 0) throw new EOFException("Negative seek offset")
    if (desired > fileLen) throw new EOFException(s"Seek past EOF: $desired > $fileLen")
    pos = desired
  }

  override def getPos: Long = pos

  override def seekToNewSource(targetPos: Long): Boolean = false

  override def read(): Int = {
    val single = new Array[Byte](1)
    val n = read(single, 0, 1)
    if (n <= 0) -1 else single(0) & 0xff
  }

  override def read(b: Array[Byte], off: Int, len: Int): Int = {
    if (b == null) throw new NullPointerException("Buffer cannot be null")
    if (off < 0 || len < 0 || len > b.length - off) throw new IndexOutOfBoundsException()
    val n = readCachedRange(pos, b, off, len)
    if (n > 0) pos += n
    n
  }

  override def read(position: Long, buffer: Array[Byte], offset: Int, length: Int): Int = {
    validatePositionedReadArgs(position, buffer, offset, length)
    readCachedRange(position, buffer, offset, length)
  }

  override def read(buf: ByteBuffer): Int = {
    val rem = buf.remaining()
    if (rem == 0) return 0
    val tmp = new Array[Byte](rem)
    val n = read(tmp, 0, rem)
    if (n > 0) buf.put(tmp, 0, n)
    n
  }

  override def close(): Unit = {
    closed = true
    if (rawStream != null) {
      rawStream.close()
    }
    super.close()
  }
}

/** Transparent Hadoop FilterFileSystem wrapper over GCS/S3A FileSystem
 *  that caches immutable 1 MiB Parquet byte ranges on local worker SSD.
 */
class FlashpointCachedGcsFS extends FilterFileSystem {
  private var cacheEnabled: Boolean = true
  private var cacheRoot: File = new File("/var/tmp/flashpoint-gcs-cache")
  private var blockBytes: Int = 1048576
  private var maxCacheBytes: Long = 20L * 1024L * 1024L * 1024L
  private var scheme: String = "gs"

  override def getScheme: String = scheme

  override def initialize(name: URI, conf: Configuration): Unit = {
    scheme = Option(name.getScheme).getOrElse("gs")
    val delegateClassName = conf.get(
      "fs.flashpoint.cache.delegate",
      "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem"
    )
    val delegateConf = new Configuration(conf)
    delegateConf.set(s"fs.${scheme}.impl", delegateClassName)

    val rawFs = Class.forName(delegateClassName).getDeclaredConstructor().newInstance().asInstanceOf[FileSystem]
    rawFs.initialize(name, delegateConf)
    this.fs = rawFs
    setConf(conf)

    cacheEnabled = conf.getBoolean("fs.flashpoint.cache.enabled", true)
    cacheRoot = new File(conf.get("fs.flashpoint.cache.dir", "/var/tmp/flashpoint-gcs-cache"))
    blockBytes = math.max(65536, conf.getInt("fs.flashpoint.cache.blockBytes", 1048576))
    maxCacheBytes = math.max(64L * 1024L * 1024L, conf.getLong("fs.flashpoint.cache.maxBytes", 20L * 1024L * 1024L * 1024L))
    if (cacheEnabled) {
      LocalBlockCache.trackedSize(cacheRoot)
    }
  }

  override def open(f: Path, bufferSize: Int): FSDataInputStream = {
    if (!cacheEnabled || !f.getName.endsWith(".parquet")) {
      return fs.open(f, bufferSize)
    }
    val status: FileStatus = fs.getFileStatus(f)
    if (!status.isFile || status.getLen <= 0L) {
      return fs.open(f, bufferSize)
    }
    val hash = LocalBlockCache.fileKey(f.toString, status.getLen, status.getModificationTime)
    new FSDataInputStream(
      new CachedParquetInputStream(
        openRaw = () => fs.open(f, bufferSize),
        fileLen = status.getLen,
        fileHash = hash,
        cacheRoot = cacheRoot,
        blockBytes = blockBytes,
        maxCacheBytes = maxCacheBytes
      )
    )
  }
}
