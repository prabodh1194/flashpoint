package io.flashpoint

import java.io.{EOFException, File, FileOutputStream, IOException}
import java.net.URI
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, StandardCopyOption, StandardOpenOption}
import java.security.MessageDigest
import java.util
import java.util.concurrent.{ArrayBlockingQueue, CompletableFuture, ConcurrentHashMap, ThreadFactory, ThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import java.util.function.IntFunction
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{BlockLocation, ByteBufferReadable, FSDataInputStream, FSInputStream, FileRange, FileStatus, FileSystem, FilterFileSystem, LocatedFileStatus, Path, RemoteIterator}
import org.apache.spark.SparkEnv
import scala.util.Try

object LocalBlockCache {
  private val inFlightKeys = ConcurrentHashMap.newKeySet[String]()
  private val openChannels = new ConcurrentHashMap[String, FileChannel]()
  private val openChannelCount = new AtomicInteger(0)
  private val hotFooterSlices = new ConcurrentHashMap[String, Array[Byte]]()
  private val hotSliceBytes = new AtomicLong(0L)

  private val MaxOpenChannels = 128
  private val MaxHotSliceEntryBytes = 256 * 1024
  private val MaxHotSlicePoolBytes = 64L * 1024L * 1024L
  private val MinCacheableLen = 512
  private val MaxCacheableLen = 32 * 1024 * 1024

  private val writerPool = {
    val tid = new AtomicInteger(1)
    val tf = new ThreadFactory {
      override def newThread(r: Runnable): Thread = {
        val t = new Thread(r, s"flashpoint-gcs-cache-writer-${tid.getAndIncrement()}")
        t.setDaemon(true)
        t
      }
    }
    new ThreadPoolExecutor(
      2,
      4,
      30L,
      TimeUnit.SECONDS,
      new ArrayBlockingQueue[Runnable](512),
      tf,
      new ThreadPoolExecutor.DiscardPolicy()
    )
  }

  def fileKey(path: String, len: Long, mtime: Long): String = {
    val md = MessageDigest.getInstance("SHA-256")
    val bytes = md.digest(s"$path|$len|$mtime".getBytes(StandardCharsets.UTF_8))
    bytes.take(16).map("%02x".format(_)).mkString
  }

  def defaultCacheDir: String = {
    val nvme = new File("/mnt/nvme")
    if (nvme.isDirectory && nvme.canWrite) "/mnt/nvme/cache"
    else "/var/tmp/flashpoint-gcs-cache"
  }

  def effectiveMaxBytes(cacheRoot: File, configuredMax: Long): Long = {
    val totalSpace = cacheRoot.getTotalSpace
    if (totalSpace > 0L && cacheRoot.getAbsolutePath.startsWith("/dev/shm")) {
      math.min(configuredMax, (totalSpace * 0.55).toLong)
    } else {
      configuredMax
    }
  }

  def initRoot(cacheRoot: File): Unit = {
    cacheRoot.mkdirs()
    Option(cacheRoot.listFiles()).foreach { files =>
      files.foreach { f =>
        if (f.isFile && f.getName.endsWith(".rng")) {
          NvmeSpaceArbiter.registerScanFile(f, f.length())
        }
      }
    }
  }

  private def cacheHotSlice(key: String, bytes: Array[Byte]): Unit = {
    if (bytes.length > MaxHotSliceEntryBytes) return
    if (hotSliceBytes.get() + bytes.length > MaxHotSlicePoolBytes) {
      hotFooterSlices.clear()
      hotSliceBytes.set(0L)
    }
    if (hotFooterSlices.putIfAbsent(key, bytes) == null) {
      hotSliceBytes.addAndGet(bytes.length.toLong)
    }
  }

  private def pooledChannel(blkFile: File): FileChannel = {
    val pathKey = blkFile.getAbsolutePath
    val existing = openChannels.get(pathKey)
    if (existing != null && existing.isOpen) return existing
    if (openChannelCount.get() >= MaxOpenChannels) {
      val it = openChannels.entrySet().iterator()
      if (it.hasNext) {
        val e = it.next()
        if (openChannels.remove(e.getKey, e.getValue)) {
          openChannelCount.decrementAndGet()
          Try(e.getValue.close())
        }
      }
    }
    val ch = FileChannel.open(blkFile.toPath, StandardOpenOption.READ)
    val prev = openChannels.putIfAbsent(pathKey, ch)
    if (prev == null) {
      openChannelCount.incrementAndGet()
      ch
    } else {
      Try(ch.close())
      prev
    }
  }

  /** Uses hot in-memory footer/dictionary cache + pooled FileChannel pread (never mmap). */
  def tryReadHit(blkFile: File, expectedLen: Int): Array[Byte] = {
    if (expectedLen <= 0) return null
    val pathKey = blkFile.getAbsolutePath
    val inRam = hotFooterSlices.get(pathKey)
    if (inRam != null && inRam.length == expectedLen) {
      return inRam
    }
    if (!blkFile.isFile || blkFile.length() != expectedLen) return null
    Try {
      val ch = pooledChannel(blkFile)
      val out = new Array[Byte](expectedLen)
      val buf = ByteBuffer.wrap(out)
      var pos = 0L
      while (buf.hasRemaining) {
        val r = ch.read(buf, pos)
        if (r < 0) return null
        pos += r
      }
      NvmeSpaceArbiter.touchScanFile(blkFile)
      cacheHotSlice(pathKey, out)
      out
    }.getOrElse {
      val stale = openChannels.remove(pathKey)
      if (stale != null) {
        openChannelCount.decrementAndGet()
        Try(stale.close())
      }
      null
    }
  }

  def enqueueAsyncWrite(cacheRoot: File, blkFile: File, bytes: Array[Byte], maxBytes: Long): Unit = {
    if (bytes == null || bytes.length < MinCacheableLen || bytes.length > MaxCacheableLen) return
    val key = blkFile.getName
    if (blkFile.exists() || !inFlightKeys.add(key)) return
    cacheHotSlice(blkFile.getAbsolutePath, bytes)
    writerPool.execute(() => {
      try {
        val cap = effectiveMaxBytes(cacheRoot, maxBytes)
        if (!blkFile.exists() && NvmeSpaceArbiter.tryAdmitScanBytes(cacheRoot, bytes.length.toLong, cap)) {
          val tmp = new File(cacheRoot, s"$key.tmp.${Thread.currentThread().getId}")
          val fos = new FileOutputStream(tmp)
          try {
            fos.write(bytes)
          } finally {
            fos.close()
          }
          try {
            Files.move(tmp.toPath, blkFile.toPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
          } catch {
            case _: Throwable =>
              Files.move(tmp.toPath, blkFile.toPath, StandardCopyOption.REPLACE_EXISTING)
          }
          NvmeSpaceArbiter.registerScanFile(blkFile, bytes.length.toLong)
        }
      } catch {
        case _: Throwable => ()
      } finally {
        inFlightKeys.remove(key)
      }
    })
  }
}

final class CachedParquetInputStream(
    openRaw: () => FSDataInputStream,
    fileLen: Long,
    fileHash: String,
    cacheRoot: File,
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

  private def rangeFile(offset: Long, length: Int): File =
    new File(cacheRoot, s"${fileHash}_${offset}_$length.rng")

  override def minSeekForVectorReads(): Int = ensureRaw().minSeekForVectorReads()

  override def maxReadSizeForVectorReads(): Int = ensureRaw().maxReadSizeForVectorReads()

  override def readVectored(
      ranges: util.List[_ <: FileRange],
      allocate: IntFunction[ByteBuffer]
  ): Unit = {
    if (closed) throw new IOException("Stream closed")
    if (ranges == null || ranges.isEmpty) return

    val missOrig = new util.ArrayList[FileRange]()
    val missProxy = new util.ArrayList[FileRange]()

    val it = ranges.iterator()
    while (it.hasNext) {
      val r = it.next()
      val off = r.getOffset
      val len = r.getLength
      val rf = rangeFile(off, len)
      val cached = LocalBlockCache.tryReadHit(rf, len)
      if (cached != null) {
        val bb = allocate.apply(len)
        bb.put(cached)
        bb.flip()
        r.setData(CompletableFuture.completedFuture(bb))
      } else {
        missOrig.add(r)
        missProxy.add(FileRange.createFileRange(off, len, r.getReference))
      }
    }

    if (!missProxy.isEmpty) {
      ensureRaw().readVectored(missProxy, allocate)
      var i = 0
      while (i < missOrig.size()) {
        val orig = missOrig.get(i)
        val proxy = missProxy.get(i)
        val rf = rangeFile(orig.getOffset, orig.getLength)
        orig.setData(proxy.getData.thenApply(bb => {
          if (bb != null) {
            val dup = bb.duplicate()
            if (dup.remaining() == orig.getLength) {
              val copy = new Array[Byte](dup.remaining())
              dup.get(copy)
              LocalBlockCache.enqueueAsyncWrite(cacheRoot, rf, copy, maxCacheBytes)
            }
          }
          bb
        }))
        i += 1
      }
    }
  }

  override def readFully(position: Long, buffer: Array[Byte], offset: Int, length: Int): Unit = {
    if (closed) throw new IOException("Stream closed")
    validatePositionedReadArgs(position, buffer, offset, length)
    if (length == 0) return

    val rf = rangeFile(position, length)
    val cached = LocalBlockCache.tryReadHit(rf, length)
    if (cached != null) {
      System.arraycopy(cached, 0, buffer, offset, length)
      return
    }

    ensureRaw().readFully(position, buffer, offset, length)
    if (length >= 512 && length <= 32 * 1024 * 1024) {
      val copy = util.Arrays.copyOfRange(buffer, offset, offset + length)
      LocalBlockCache.enqueueAsyncWrite(cacheRoot, rf, copy, maxCacheBytes)
    }
  }

  override def read(position: Long, buffer: Array[Byte], offset: Int, length: Int): Int = {
    if (closed) throw new IOException("Stream closed")
    validatePositionedReadArgs(position, buffer, offset, length)
    if (length == 0) return 0
    if (position >= fileLen) return -1

    val expected = math.min(length.toLong, fileLen - position).toInt
    val rf = rangeFile(position, expected)
    val cached = LocalBlockCache.tryReadHit(rf, expected)
    if (cached != null) {
      System.arraycopy(cached, 0, buffer, offset, expected)
      return expected
    }

    val n = ensureRaw().read(position, buffer, offset, length)
    if (n >= 512 && n <= 32 * 1024 * 1024) {
      val actualRf = if (n == expected) rf else rangeFile(position, n)
      val copy = util.Arrays.copyOfRange(buffer, offset, offset + n)
      LocalBlockCache.enqueueAsyncWrite(cacheRoot, actualRf, copy, maxCacheBytes)
    }
    n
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
    if (closed) throw new IOException("Stream closed")
    if (b == null) throw new NullPointerException("Buffer cannot be null")
    if (off < 0 || len < 0 || len > b.length - off) throw new IndexOutOfBoundsException()
    if (len == 0) return 0
    if (pos >= fileLen) return -1

    val expected = math.min(len.toLong, fileLen - pos).toInt
    val rf = rangeFile(pos, expected)
    val cached = LocalBlockCache.tryReadHit(rf, expected)
    if (cached != null) {
      System.arraycopy(cached, 0, b, off, expected)
      pos += expected
      return expected
    }

    val raw = ensureRaw()
    if (raw.getPos != pos) {
      raw.seek(pos)
    }
    val n = raw.read(b, off, len)
    if (n > 0) {
      if (n >= 512 && n <= 32 * 1024 * 1024) {
        val actualRf = if (n == expected) rf else rangeFile(pos, n)
        val copy = util.Arrays.copyOfRange(b, off, off + n)
        LocalBlockCache.enqueueAsyncWrite(cacheRoot, actualRf, copy, maxCacheBytes)
      }
      pos += n
    }
    n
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

/** Transparent Hadoop FilterFileSystem wrapper over GCS/local FileSystem
 *  that caches Parquet byte ranges and readVectored responses asynchronously in /dev/shm.
 */
class FlashpointCachedGcsFS extends FilterFileSystem {
  private var cacheEnabled: Boolean = true
  private var cacheRoot: File = new File(LocalBlockCache.defaultCacheDir)
  private var maxCacheBytes: Long = 8L * 1024L * 1024L * 1024L
  private var scheme: String = "gs"

  override def getScheme: String = scheme

  override def initialize(name: URI, conf: Configuration): Unit = {
    scheme = Option(name.getScheme).getOrElse("gs")
    val delegateClassName = conf.get(
      "fs.flashpoint.cache.delegate",
      "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem"
    )
    val delegateConf = new Configuration(conf)
    delegateConf.set(s"fs.$scheme.impl", delegateClassName)

    val rawFs = Class.forName(delegateClassName).getDeclaredConstructor().newInstance().asInstanceOf[FileSystem]
    rawFs.initialize(name, delegateConf)
    this.fs = rawFs
    setConf(conf)

    cacheEnabled = conf.getBoolean("fs.flashpoint.cache.enabled", true)
    cacheRoot = new File(conf.get("fs.flashpoint.cache.dir", LocalBlockCache.defaultCacheDir))
    maxCacheBytes = math.max(64L * 1024L * 1024L, conf.getLong("fs.flashpoint.cache.maxBytes", 8L * 1024L * 1024L * 1024L))
    if (cacheEnabled) {
      LocalBlockCache.initRoot(cacheRoot)
    }
  }

  private def resolveLiveWorkerHosts(): Array[String] = {
    val explicit = Option(getConf)
      .flatMap(c => Option(c.get("fs.flashpoint.consistentHashHosts", "")))
      .map(_.split(",").map(_.trim).filter(_.nonEmpty))
      .getOrElse(Array.empty[String])
    if (explicit.nonEmpty) return explicit.distinct.sorted

    val envHosts = Try {
      val env = SparkEnv.get
      if (env != null && env.blockManager != null) {
        val peers = env.blockManager.master.getPeers(env.blockManager.blockManagerId)
        peers.filter(!_.isDriver).map(_.host).distinct.sorted.toArray
      } else {
        Array.empty[String]
      }
    }.getOrElse(Array.empty[String])
    envHosts
  }

  def consistentHashLocations(path: Path, fileLen: Long, start: Long, len: Long): Array[BlockLocation] = {
    val hosts = resolveLiveWorkerHosts()
    if (hosts.isEmpty || len <= 0L) return Array.empty[BlockLocation]
    val chunkSize = 64L * 1024L * 1024L
    val bucketIdx = if (fileLen <= chunkSize) 0L else start / chunkSize
    val hash = ConsistentHashRing.hashString64(s"${path.toString}#$bucketIdx")
    val picked = hosts(ConsistentHashRing.jumpConsistentHash(hash, hosts.length))
    Array(new BlockLocation(Array(picked), Array(picked), start, len))
  }

  override def getFileBlockLocations(status: FileStatus, start: Long, len: Long): Array[BlockLocation] = {
    if (status == null) return super.getFileBlockLocations(status, start, len)
    val consistent = consistentHashLocations(status.getPath, status.getLen, start, len)
    if (consistent.nonEmpty) consistent else super.getFileBlockLocations(status, start, len)
  }

  override def listLocatedStatus(f: Path): RemoteIterator[LocatedFileStatus] = {
    val delegateIt = super.listLocatedStatus(f)
    new RemoteIterator[LocatedFileStatus] {
      override def hasNext: Boolean = delegateIt.hasNext
      override def next(): LocatedFileStatus = {
        val status = delegateIt.next()
        val consistent = consistentHashLocations(status.getPath, status.getLen, 0L, math.max(1L, status.getLen))
        if (consistent.nonEmpty) new LocatedFileStatus(status, consistent) else status
      }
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
        maxCacheBytes = maxCacheBytes
      )
    )
  }
}
