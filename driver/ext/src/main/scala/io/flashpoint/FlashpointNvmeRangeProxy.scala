package io.flashpoint

import com.sun.net.httpserver.{HttpExchange, HttpServer}
import java.io.{File, FileOutputStream, IOException}
import java.net.{InetSocketAddress, URI}
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, StandardCopyOption, StandardOpenOption}
import java.security.MessageDigest
import java.time.Duration
import java.util.concurrent.{CompletableFuture, ConcurrentHashMap, Executors}
import scala.util.Try

/** Lightweight local NVMe HTTP range-caching proxy (aligned 4 MiB chunks) for both
 *  Comet Rust `object_store` and JVM HTTP Parquet scans. Uses FileChannel pread/pwrite
 *  plus NvmeSpaceArbiter admission control and single-flight miss coalescing.
 */
final class FlashpointNvmeRangeProxy(
    port: Int,
    cacheRoot: File,
    maxCacheBytes: Long,
    defaultUpstreamBase: String = "https://storage.googleapis.com"
) {
  val ChunkBytes: Int = 4 * 1024 * 1024
  val ExactPageMaxBytes: Int = 256 * 1024

  private val client = HttpClient.newBuilder()
    .connectTimeout(Duration.ofSeconds(10))
    .followRedirects(HttpClient.Redirect.NORMAL)
    .build()

  private val inFlightChunks = new ConcurrentHashMap[String, CompletableFuture[File]]()
  @volatile private var server: HttpServer = _
  @volatile private var boundPort: Int = port
  @volatile private var cachedGceToken: String = ""
  @volatile private var cachedGceTokenExpiryMs: Long = 0L

  private def resolveAuthHeader(incoming: Option[String]): Option[String] = {
    if (incoming.isDefined) return incoming
    if (!defaultUpstreamBase.contains("storage.googleapis.com")) return None
    val now = System.currentTimeMillis()
    if (cachedGceToken.nonEmpty && now < cachedGceTokenExpiryMs) return Some(cachedGceToken)
    Try {
      val req = HttpRequest.newBuilder(
        URI.create("http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token")
      ).header("Metadata-Flavor", "Google")
        .timeout(Duration.ofSeconds(2))
        .GET()
        .build()
      val resp = client.send(req, HttpResponse.BodyHandlers.ofString())
      if (resp.statusCode() == 200) {
        val body = resp.body()
        val tokOpt = "\"access_token\"\\s*:\\s*\"([^\"]+)\"".r.findFirstMatchIn(body).map(_.group(1))
        val expSec = "\"expires_in\"\\s*:\\s*(\\d+)".r.findFirstMatchIn(body).flatMap(m => Try(m.group(1).toLong).toOption).getOrElse(300L)
        tokOpt.map { tok =>
          val bearer = s"Bearer $tok"
          cachedGceToken = bearer
          cachedGceTokenExpiryMs = now + math.max(30L, expSec - 60L) * 1000L
          bearer
        }
      } else None
    }.toOption.flatten
  }

  def start(): Int = {
    cacheRoot.mkdirs()
    val srv = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 128)
    srv.setExecutor(Executors.newFixedThreadPool(16))
    srv.createContext("/", (ex: HttpExchange) => handleRequest(ex))
    srv.start()
    server = srv
    boundPort = srv.getAddress.getPort
    boundPort
  }

  def actualPort: Int = boundPort

  def stop(): Unit = {
    if (server != null) {
      server.stop(0)
      server = null
    }
  }

  private def resolveUpstreamUrl(ex: HttpExchange): String = {
    val hdr = Option(ex.getRequestHeaders.getFirst("X-Flashpoint-Upstream")).map(_.trim).filter(_.nonEmpty)
    if (hdr.isDefined) return hdr.get
    val rawPath = ex.getRequestURI.getRawPath
    val query = Option(ex.getRequestURI.getRawQuery).map("?" + _).getOrElse("")
    if (rawPath.startsWith("/proxy/")) {
      val rem = rawPath.stripPrefix("/proxy/")
      val firstSlash = rem.indexOf('/')
      if (firstSlash > 0) {
        val schemeHost = rem.substring(0, firstSlash)
        val rest = rem.substring(firstSlash)
        if (schemeHost.startsWith("http://") || schemeHost.startsWith("https://")) {
          return s"$schemeHost$rest$query"
        }
        val scheme = if (schemeHost.contains("127.0.0.1") || schemeHost.contains("localhost")) "http" else "https"
        return s"$scheme://$schemeHost$rest$query"
      }
    }
    s"${defaultUpstreamBase.stripSuffix("/")}$rawPath$query"
  }

  private def parseRange(rangeHdr: String): Option[(Long, Long)] = {
    if (rangeHdr == null || !rangeHdr.startsWith("bytes=")) return None
    val parts = rangeHdr.stripPrefix("bytes=").split("-", 2)
    if (parts.length != 2) return None
    val start = Try(parts(0).trim.toLong).toOption
    val end = Try(parts(1).trim.toLong).toOption
    (start, end) match {
      case (Some(s), Some(e)) if s >= 0L && e >= s => Some((s, e))
      case _                                       => None
    }
  }

  private def handleRequest(ex: HttpExchange): Unit = {
    try {
      val upstreamUrl = resolveUpstreamUrl(ex)
      val authHdr = resolveAuthHeader(Option(ex.getRequestHeaders.getFirst("Authorization")))
      val rangeOpt = Option(ex.getRequestHeaders.getFirst("Range")).flatMap(parseRange)

      if ("HEAD".equalsIgnoreCase(ex.getRequestMethod) || rangeOpt.isEmpty) {
        forwardPassthrough(ex, upstreamUrl, authHdr)
        return
      }

      val (reqStart, reqEnd) = rangeOpt.get
      val requestedLen = (reqEnd - reqStart + 1L).toInt
      val rangeMode = Option(ex.getRequestHeaders.getFirst("X-Flashpoint-Range-Mode")).getOrElse("")
      if (requestedLen <= ExactPageMaxBytes && ("exact".equalsIgnoreCase(rangeMode) || requestedLen <= 65536)) {
        serveExactPageRange(ex, upstreamUrl, reqStart, reqEnd, authHdr)
        return
      }
      val firstChunk = reqStart / ChunkBytes
      val lastChunk = reqEnd / ChunkBytes

      val out = new Array[Byte](requestedLen)
      var outOff = 0
      var allHits = true
      var chunkIdx = firstChunk
      while (chunkIdx <= lastChunk) {
        val chunkStart = chunkIdx * ChunkBytes
        val (chunkFile, hit) = fetchOrWarmChunk(upstreamUrl, chunkIdx, chunkStart, authHdr)
        if (!hit) allHits = false
        if (chunkFile == null || !chunkFile.isFile) {
          forwardPassthrough(ex, upstreamUrl, authHdr)
          return
        }
        val sliceStart = math.max(reqStart, chunkStart)
        val fileLen = chunkFile.length()
        val chunkEnd = chunkStart + fileLen - 1L
        val sliceEnd = math.min(reqEnd, chunkEnd)
        if (sliceEnd >= sliceStart) {
          val n = (sliceEnd - sliceStart + 1L).toInt
          preadInto(chunkFile, (sliceStart - chunkStart), out, outOff, n)
          NvmeSpaceArbiter.touchScanFile(chunkFile)
          outOff += n
        }
        chunkIdx += 1L
      }

      val actualEnd = reqStart + outOff - 1L
      ex.getResponseHeaders.set("Content-Range", s"bytes $reqStart-$actualEnd/*")
      ex.getResponseHeaders.set("X-Flashpoint-Cache", if (allHits) "HIT" else "MISS")
      ex.sendResponseHeaders(206, outOff.toLong)
      val os = ex.getResponseBody
      try {
        os.write(out, 0, outOff)
      } finally {
        os.close()
      }
    } catch {
      case _: Throwable =>
        Try(ex.sendResponseHeaders(502, -1))
    } finally {
      ex.close()
    }
  }

  private def exactPageFileFor(url: String, start: Long, end: Long): File = {
    val md = MessageDigest.getInstance("SHA-256")
    val dig = md.digest(url.getBytes(StandardCharsets.UTF_8)).take(16).map("%02x".format(_)).mkString
    new File(cacheRoot, s"${dig}_p${start}_${end}.pg")
  }

  private def serveExactPageRange(
      ex: HttpExchange,
      upstreamUrl: String,
      reqStart: Long,
      reqEnd: Long,
      authHdr: Option[String]
  ): Unit = {
    val file = exactPageFileFor(upstreamUrl, reqStart, reqEnd)
    val (bytesOpt, hit) = if (file.isFile && file.length() > 0L) {
      NvmeSpaceArbiter.touchScanFile(file)
      (Some(Files.readAllBytes(file.toPath)), true)
    } else {
      val builder = HttpRequest.newBuilder(URI.create(upstreamUrl))
        .GET()
        .timeout(Duration.ofSeconds(30))
        .header("Range", s"bytes=$reqStart-$reqEnd")
      authHdr.foreach(h => builder.header("Authorization", h))
      val resp = client.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray())
      if (resp.statusCode() != 200 && resp.statusCode() != 206) {
        (None, false)
      } else {
        val body = resp.body()
        if (NvmeSpaceArbiter.tryAdmitScanBytes(cacheRoot, body.length.toLong, maxCacheBytes)) {
          writeAtomic(file, body)
          NvmeSpaceArbiter.registerScanFile(file, body.length.toLong)
        }
        (Some(body), false)
      }
    }
    bytesOpt match {
      case Some(body) =>
        val actualEnd = reqStart + body.length.toLong - 1L
        ex.getResponseHeaders.set("Content-Range", s"bytes $reqStart-$actualEnd/*")
        ex.getResponseHeaders.set("X-Flashpoint-Cache", if (hit) "HIT-EXACT" else "MISS-EXACT")
        ex.sendResponseHeaders(206, body.length.toLong)
        val os = ex.getResponseBody
        try os.write(body) finally os.close()
      case None =>
        forwardPassthrough(ex, upstreamUrl, authHdr)
    }
  }

  private def chunkFileFor(url: String, chunkIdx: Long): File = {
    val md = MessageDigest.getInstance("SHA-256")
    val dig = md.digest(url.getBytes(StandardCharsets.UTF_8)).take(16).map("%02x".format(_)).mkString
    new File(cacheRoot, s"${dig}_c$chunkIdx.blk")
  }

  private def fetchOrWarmChunk(
      upstreamUrl: String,
      chunkIdx: Long,
      chunkStart: Long,
      authHdr: Option[String]
  ): (File, Boolean) = {
    val file = chunkFileFor(upstreamUrl, chunkIdx)
    if (file.isFile && file.length() > 0L) return (file, true)

    val flightKey = file.getName
    val ours = new CompletableFuture[File]()
    val existing = inFlightChunks.putIfAbsent(flightKey, ours)
    if (existing != null) {
      return (Try(existing.get()).getOrElse(null), true)
    }

    try {
      if (file.isFile && file.length() > 0L) {
        ours.complete(file)
        return (file, true)
      }
      val chunkEnd = chunkStart + ChunkBytes - 1L
      val builder = HttpRequest.newBuilder(URI.create(upstreamUrl))
        .GET()
        .timeout(Duration.ofSeconds(30))
        .header("Range", s"bytes=$chunkStart-$chunkEnd")
      authHdr.foreach(h => builder.header("Authorization", h))

      val resp = client.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray())
      if (resp.statusCode() != 200 && resp.statusCode() != 206) {
        ours.complete(null)
        return (null, false)
      }
      val bytes = resp.body()
      if (NvmeSpaceArbiter.tryAdmitScanBytes(cacheRoot, bytes.length.toLong, maxCacheBytes)) {
        writeAtomic(file, bytes)
        NvmeSpaceArbiter.registerScanFile(file, bytes.length.toLong)
        ours.complete(file)
        (file, false)
      } else {
        // Under high shuffle pressure, write a short-lived un-cached temp buffer or passthrough.
        ours.complete(null)
        (null, false)
      }
    } catch {
      case _: Throwable =>
        ours.complete(null)
        (null, false)
    } finally {
      inFlightChunks.remove(flightKey)
    }
  }

  private def preadInto(file: File, pos: Long, dst: Array[Byte], off: Int, len: Int): Unit = {
    val ch = FileChannel.open(file.toPath, StandardOpenOption.READ)
    try {
      val buf = ByteBuffer.wrap(dst, off, len)
      var curPos = pos
      while (buf.hasRemaining) {
        val r = ch.read(buf, curPos)
        if (r < 0) throw new IOException(s"Unexpected EOF preading ${file.getName}")
        curPos += r
      }
    } finally {
      ch.close()
    }
  }

  private def writeAtomic(dest: File, bytes: Array[Byte]): Unit = {
    val tmp = new File(cacheRoot, s"${dest.getName}.tmp.${Thread.currentThread().getId}")
    val fos = new FileOutputStream(tmp)
    try {
      fos.write(bytes)
    } finally {
      fos.close()
    }
    try {
      Files.move(tmp.toPath, dest.toPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
    } catch {
      case _: Throwable =>
        Files.move(tmp.toPath, dest.toPath, StandardCopyOption.REPLACE_EXISTING)
    }
  }

  private def forwardPassthrough(ex: HttpExchange, upstreamUrl: String, authHdr: Option[String]): Unit = {
    val isHead = "HEAD".equalsIgnoreCase(ex.getRequestMethod)
    val builder = HttpRequest.newBuilder(URI.create(upstreamUrl)).timeout(Duration.ofSeconds(30))
    if (isHead) builder.method("HEAD", HttpRequest.BodyPublishers.noBody()) else builder.GET()
    Option(ex.getRequestHeaders.getFirst("Range")).foreach(r => builder.header("Range", r))
    authHdr.foreach(h => builder.header("Authorization", h))

    val resp = client.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray())
    val body = if (isHead) Array.emptyByteArray else resp.body()
    resp.headers().firstValue("Content-Range").ifPresent(v => ex.getResponseHeaders.set("Content-Range", v))
    ex.getResponseHeaders.set("X-Flashpoint-Cache", "BYPASS")
    ex.sendResponseHeaders(resp.statusCode(), if (isHead) -1L else body.length.toLong)
    if (!isHead && body.nonEmpty) {
      val os = ex.getResponseBody
      try {
        os.write(body)
      } finally {
        os.close()
      }
    }
  }
}

object FlashpointNvmeRangeProxy {
  def main(args: Array[String]): Unit = {
    val port = if (args.length > 0) args(0).toInt else 18080
    val dir = if (args.length > 1) new File(args(1)) else new File("/mnt/nvme/cache/http-range")
    val maxBytes = if (args.length > 2) args(2).toLong else 193273528320L
    val proxy = new FlashpointNvmeRangeProxy(port, dir, maxBytes)
    val actual = proxy.start()
    println(s"[FP-NVME-PROXY] listening on 127.0.0.1:$actual dir=${dir.getAbsolutePath} maxBytes=$maxBytes")
    Thread.currentThread().join()
  }
}
