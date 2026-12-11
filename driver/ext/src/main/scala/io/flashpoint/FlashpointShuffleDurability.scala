package io.flashpoint {

  import java.io.{BufferedInputStream, ByteArrayOutputStream, File, FileInputStream, FilenameFilter}
  import java.nio.charset.StandardCharsets
  import java.util.concurrent.{ArrayBlockingQueue, CompletableFuture, ConcurrentHashMap, ThreadFactory, ThreadPoolExecutor, TimeUnit}
  import java.util.concurrent.atomic.AtomicInteger
  import org.apache.hadoop.conf.Configuration
  import org.apache.hadoop.fs.{FileSystem, Path}
  import org.apache.spark.{FlashpointMapStatusBridge, SparkConf}
  import org.apache.spark.api.plugin.{DriverPlugin, ExecutorPlugin, SparkPlugin}
  import org.apache.spark.shuffle.api.{ShuffleDataIO, ShuffleDriverComponents, ShuffleExecutorComponents}
  import org.apache.spark.storage.BlockManagerId
  import scala.util.Try

  /** Jumps consistently into [0, buckets) without external ring state. */
  object ConsistentHashRing {
    def jumpConsistentHash(key: Long, buckets: Int): Int = {
      if (buckets <= 1) return 0
      var b: Long = -1L
      var j: Long = 0L
      var k: Long = key
      while (j < buckets) {
        b = j
        k = k * 2862933555777941757L + 1L
        j = ((b + 1L) * (1L << 31).toDouble / ((k >>> 33) + 1L).toDouble).toLong
      }
      b.toInt
    }

    def hashString64(value: String): Long = {
      var h = -3750763034362895579L
      var i = 0
      while (i < value.length) {
        h ^= value.charAt(i)
        h *= 1099511628211L
        i += 1
      }
      h
    }

    def electPeer(shuffleId: Int, mapId: Long, peers: Seq[BlockManagerId]): Option[BlockManagerId] = {
      if (peers.isEmpty) return None
      val sorted = peers.sortBy(p => s"${p.host}:${p.port}:${p.executorId}")
      val key = (shuffleId.toLong << 32) ^ mapId
      val idx = jumpConsistentHash(key, sorted.size)
      Some(sorted(idx))
    }
  }

  /** Manages async write-back of committed shuffle (.data/.index) + durability manifests
   *  onto object storage (gs://, s3://, or file://) and read-side peer hydration.
   */
  object FlashpointDurableShuffleStore {
    private val flushPool = {
      val seq = new AtomicInteger(1)
      val tf = new ThreadFactory {
        override def newThread(r: Runnable): Thread = {
          val t = new Thread(r, s"flashpoint-shuffle-flush-${seq.getAndIncrement()}")
          t.setDaemon(true)
          t
        }
      }
      new ThreadPoolExecutor(
        2,
        4,
        30L,
        TimeUnit.SECONDS,
        new ArrayBlockingQueue[Runnable](1024),
        tf,
        new ThreadPoolExecutor.CallerRunsPolicy()
      )
    }

    private val inflightFlushes = new ConcurrentHashMap[String, CompletableFuture[Boolean]]()
    private val deadExecutors = ConcurrentHashMap.newKeySet[String]()
    @volatile private var durableRootUri: String = ""
    @volatile private var hadoopConf: Configuration = new Configuration()

    def configure(conf: SparkConf): Unit = {
      durableRootUri = conf.get("spark.flashpoint.shuffle.durableUri", "").trim
      val hconf = new Configuration()
      conf.getAll.foreach { case (k, v) =>
        if (k.startsWith("spark.hadoop.")) {
          hconf.set(k.stripPrefix("spark.hadoop."), v)
        }
      }
      hadoopConf = hconf
    }

    def resolveAppId(conf: SparkConf, sc: org.apache.spark.SparkContext = null): String = {
      val fromSc = if (sc != null) Try(Option(sc.applicationId)).toOption.flatten.filter(_.nonEmpty) else None
      fromSc
        .orElse(Option(conf.get("spark.app.id", null)).filter(_.nonEmpty))
        .orElse(Try(Option(org.apache.spark.SparkEnv.get.conf.get("spark.app.id", null))).toOption.flatten.filter(_.nonEmpty))
        .getOrElse("flashpoint-app")
    }

    def resolveRoot(conf: SparkConf): String = {
      if (durableRootUri.nonEmpty) durableRootUri
      else conf.get("spark.flashpoint.shuffle.durableUri", "").trim
    }

    def markExecutorDead(executorId: String): Unit =
      if (executorId != null && executorId.nonEmpty) deadExecutors.add(executorId)

    def isExecutorDead(executorId: String): Boolean =
      executorId != null && deadExecutors.contains(executorId)

    def segmentKey(shuffleId: Int, mapId: Long): String = s"$shuffleId:$mapId"

    private def mapPrefix(rootUri: String, appId: String, shuffleId: Int, mapId: Long): Path = {
      val cleanRoot = rootUri.stripSuffix("/")
      new Path(s"$cleanRoot/$appId/$shuffleId/$mapId")
    }

    def enqueueAsyncFlush(
        conf: SparkConf,
        appId: String,
        shuffleId: Int,
        mapId: Long,
        dataFile: File,
        indexFile: File
    ): Unit = {
      if (dataFile == null || indexFile == null || !dataFile.isFile || !indexFile.isFile) return
      val key = segmentKey(shuffleId, mapId)
      val bytes = dataFile.length() + indexFile.length()
      NvmeSpaceArbiter.markShufflePinned(key, bytes)

      val root = resolveRoot(conf)
      val minBytes = conf.getLong("spark.flashpoint.shuffle.asyncFlushMinBytes", 0L)
      if (root.isEmpty || bytes < minBytes) return

      val future = new CompletableFuture[Boolean]()
      if (inflightFlushes.putIfAbsent(key, future) != null) return

      flushPool.execute(() => {
        var ok = false
        try {
          val dir = mapPrefix(root, appId, shuffleId, mapId)
          val fs = dir.getFileSystem(hadoopConf)
          fs.mkdirs(dir)
          copyLocalFileAtomically(fs, dataFile, new Path(dir, "shuffle.data"))
          copyLocalFileAtomically(fs, indexFile, new Path(dir, "shuffle.index"))
          val manifestBytes =
            s"""{"shuffle_id":$shuffleId,"map_id":$mapId,"data_bytes":${dataFile.length()},"state":"DURABLE"}"""
              .getBytes(StandardCharsets.UTF_8)
          writeBytesAtomically(fs, new Path(dir, "shuffle.manifest"), manifestBytes)
          NvmeSpaceArbiter.markShuffleDurable(key, Seq(dataFile, indexFile))
          ok = true
        } catch {
          case _: Throwable => ok = false
        } finally {
          future.complete(ok)
          inflightFlushes.remove(key)
        }
      })
    }

    def awaitAndFetchDurableFiles(
        conf: SparkConf,
        appId: String,
        shuffleId: Int,
        mapId: Long,
        gracePollMs: Long = 1500L
    ): Option[(Array[Byte], Array[Byte])] = {
      val key = segmentKey(shuffleId, mapId)
      val pending = inflightFlushes.get(key)
      if (pending != null && gracePollMs > 0L) {
        Try(pending.get(gracePollMs, TimeUnit.MILLISECONDS))
      }
      val root = resolveRoot(conf)
      if (root.isEmpty) return None

      val dir = mapPrefix(root, appId, shuffleId, mapId)
      val fs = dir.getFileSystem(hadoopConf)
      val manifestPath = new Path(dir, "shuffle.manifest")
      val dataPath = new Path(dir, "shuffle.data")
      val indexPath = new Path(dir, "shuffle.index")

      val deadline = System.nanoTime() + gracePollMs * 1_000_000L
      while (!fs.exists(manifestPath) && System.nanoTime() < deadline) {
        Thread.sleep(50L)
      }
      if (!fs.exists(manifestPath) || !fs.exists(dataPath) || !fs.exists(indexPath)) {
        return None
      }
      Some((readAllBytes(fs, dataPath), readAllBytes(fs, indexPath)))
    }

    def asyncDeleteShuffle(conf: SparkConf, appId: String, shuffleId: Int): Unit = {
      val root = resolveRoot(conf)
      if (root.isEmpty) return
      flushPool.execute(() => {
        Try {
          val cleanRoot = root.stripSuffix("/")
          val shuffleDir = new Path(s"$cleanRoot/$appId/$shuffleId")
          val fs = shuffleDir.getFileSystem(hadoopConf)
          if (fs.exists(shuffleDir)) fs.delete(shuffleDir, true)
        }
      })
    }

    private def copyLocalFileAtomically(fs: FileSystem, src: File, dest: Path): Unit = {
      val tmp = new Path(dest.getParent, s"${dest.getName}.uploading.${Thread.currentThread().getId}")
      val in = new BufferedInputStream(new FileInputStream(src), 262144)
      val out = fs.create(tmp, true)
      try {
        val buf = new Array[Byte](262144)
        var read = in.read(buf)
        while (read >= 0) {
          if (read > 0) out.write(buf, 0, read)
          read = in.read(buf)
        }
      } finally {
        Try(in.close())
        Try(out.close())
      }
      fs.delete(dest, false)
      if (!fs.rename(tmp, dest)) {
        fs.delete(tmp, false)
        throw new java.io.IOException(s"Failed to commit durable shuffle object $dest")
      }
    }

    private def writeBytesAtomically(fs: FileSystem, dest: Path, bytes: Array[Byte]): Unit = {
      val tmp = new Path(dest.getParent, s"${dest.getName}.uploading.${Thread.currentThread().getId}")
      val out = fs.create(tmp, true)
      try {
        out.write(bytes)
      } finally {
        Try(out.close())
      }
      fs.delete(dest, false)
      fs.rename(tmp, dest)
    }

    private def readAllBytes(fs: FileSystem, path: Path): Array[Byte] = {
      val in = fs.open(path)
      val baos = new ByteArrayOutputStream()
      try {
        val buf = new Array[Byte](131072)
        var n = in.read(buf)
        while (n >= 0) {
          if (n > 0) baos.write(buf, 0, n)
          n = in.read(buf)
        }
        baos.toByteArray
      } finally {
        Try(in.close())
      }
    }
  }

  /** Thin ShuffleDataIO plugin keeping DAGScheduler supportsReliableStorage() = true. */
  final class FlashpointShuffleDataIO(conf: SparkConf) extends ShuffleDataIO {
    private val delegate = new org.apache.spark.flashpoint.FlashpointShuffleDataIOImpl(conf)

    override def executor(): ShuffleExecutorComponents = delegate.executor()

    override def driver(): ShuffleDriverComponents = delegate.driver()
  }

  /** SparkPlugin entrypoint registering Driver Relocation RPC & wrapping ShuffleManager in-place. */
  final class FlashpointNvmePlugin extends SparkPlugin {
    private val impl = new org.apache.spark.flashpoint.FlashpointNvmePluginImpl()

    override def driverPlugin(): DriverPlugin = impl.driverPlugin()

    override def executorPlugin(): ExecutorPlugin = impl.executorPlugin()
  }
}

package org.apache.spark.flashpoint {

  import io.flashpoint.{ConsistentHashRing, FlashpointDurableShuffleStore, NvmeSpaceArbiter}
  import java.util.{Map => JMap}
  import java.util.concurrent.{CompletableFuture, ConcurrentHashMap, TimeUnit}
  import org.apache.spark.{FlashpointMapStatusBridge, ShuffleDependency, SparkConf, SparkContext, SparkEnv, TaskContext}
  import org.apache.spark.api.plugin.{DriverPlugin, ExecutorPlugin, PluginContext}
  import org.apache.spark.rpc.{RpcAddress, RpcCallContext, RpcEndpoint, RpcEndpointRef, RpcEnv, RpcTimeout}
  import org.apache.spark.scheduler.MapStatus
  import org.apache.spark.shuffle.{BaseShuffleHandle, FetchFailedException, IndexShuffleBlockResolver, ShuffleBlockResolver, ShuffleHandle, ShuffleManager, ShuffleReadMetricsReporter, ShuffleReader, ShuffleWriteMetricsReporter, ShuffleWriter}
  import org.apache.spark.shuffle.api.{ShuffleDataIO, ShuffleDriverComponents, ShuffleExecutorComponents}
  import org.apache.spark.shuffle.sort.io.{LocalDiskShuffleDataIO, LocalDiskShuffleDriverComponents}
  import org.apache.spark.storage.{BlockManagerId, ShuffleBlockId}
  import scala.util.Try

  final case class RelocateShuffleRequest(
      shuffleId: Int,
      mapId: Long,
      mapIndex: Int,
      deadExecutorId: String
  ) extends Serializable

  final case class RelocateShuffleResponse(
      hydrated: Boolean,
      peerBmId: Option[BlockManagerId],
      reason: String
  ) extends Serializable

  final case class HydrateShuffleFiles(shuffleId: Int, mapId: Long) extends Serializable
  final case class HydrateShuffleAck(ok: Boolean, detail: String) extends Serializable
  final case class RegisterPeerEndpoint(executorId: String, endpointRef: RpcEndpointRef) extends Serializable
  final case class ProactiveRelocateExecutor(executorId: String) extends Serializable
  final case class RestoreShuffleRequest(shuffleId: Int) extends Serializable
  final case class RestoreShuffleResponse(restored: Int, complete: Boolean) extends Serializable
  final case class RecordMapStatus(shuffleId: Int, mapIndex: Int, status: MapStatus) extends Serializable

  /** Driver RPC endpoint coordinating single-flight Peer Hydration & MapStatus relocation. */
  final class FlashpointRelocationDriverRpc(
      override val rpcEnv: RpcEnv,
      sc: SparkContext,
      conf: SparkConf
  ) extends RpcEndpoint {

    private lazy val resolver: IndexShuffleBlockResolver =
      FlashpointMapStatusBridge.resolverFor(FlashpointMapStatusBridge.currentShuffleManager)

    private def currentAppId: String = FlashpointDurableShuffleStore.resolveAppId(conf, sc)
    private val peerRefs = new ConcurrentHashMap[String, RpcEndpointRef]()
    private val inFlightRelocations = new ConcurrentHashMap[String, CompletableFuture[RelocateShuffleResponse]]()
    private val relocatedPeers = new ConcurrentHashMap[String, BlockManagerId]()
    private val savedStatuses = new ConcurrentHashMap[(Int, Int), (MapStatus, String)]()
    private val askTimeout = rpcEnv.defaultLookupTimeout

    def snapshotMapStatuses(): Unit = {
      FlashpointMapStatusBridge.snapshotAllMapStatuses().foreach { case (sid, idx, ms) =>
        val execId = if (ms.location != null) ms.location.executorId else ""
        savedStatuses.putIfAbsent((sid, idx), (ms, execId))
      }
    }

    override def receive: PartialFunction[Any, Unit] = {
      case RegisterPeerEndpoint(execId, ref) =>
        peerRefs.put(execId, ref)

      case RecordMapStatus(sid, idx, ms) =>
        if (ms != null) {
          val execId = if (ms.location != null) ms.location.executorId else ""
          savedStatuses.put((sid, idx), (ms, execId))
        }

      case ProactiveRelocateExecutor(deadExecId) =>
        relocateAllForDeadExecutor(deadExecId)
    }

    def relocateAllForDeadExecutor(deadExecId: String): Unit = {
      snapshotMapStatuses()
      FlashpointDurableShuffleStore.markExecutorDead(deadExecId)
      val lost = FlashpointMapStatusBridge.allMapOutputsOnExecutor(deadExecId)
      if (lost.nonEmpty) {
        println(s"[FP-HYDRATE-PROACTIVE] dead=$deadExecId relocating=${lost.size} map outputs")
        lost.foreach { case (shufId, mapId, mapIdx) =>
          handleRelocate(RelocateShuffleRequest(shufId, mapId, mapIdx, deadExecId))
        }
      }
    }

    def handleRestoreShuffle(shuffleId: Int): RestoreShuffleResponse = synchronized {
      val missing = FlashpointMapStatusBridge.missingMapIndices(shuffleId)
      if (missing.isEmpty) return RestoreShuffleResponse(0, complete = true)
      val liveBms = FlashpointMapStatusBridge
        .liveWorkerBlockManagers(sc, "")
        .filter(bm => !FlashpointDurableShuffleStore.isExecutorDead(bm.executorId))
      val liveById = liveBms.map(bm => bm.executorId -> bm).toMap
      var restored = 0
      missing.foreach { idx =>
        Option(savedStatuses.get((shuffleId, idx))).foreach { case (savedMs, origExec) =>
          liveById.get(origExec) match {
            case Some(liveBm) =>
              if (FlashpointMapStatusBridge.relocateMapOutput(shuffleId, savedMs.mapId, idx, liveBm, Some(savedMs))) {
                restored += 1
              }
            case None =>
              FlashpointDurableShuffleStore.markExecutorDead(origExec)
              val req = RelocateShuffleRequest(shuffleId, savedMs.mapId, idx, origExec)
              val key = s"$shuffleId:${savedMs.mapId}:$idx"
              val resp = executeSingleFlightRelocation(req, key, Some(savedMs))
              if (resp.hydrated) restored += 1
          }
        }
      }
      val nowComplete = FlashpointMapStatusBridge.missingMapIndices(shuffleId).isEmpty
      if (restored > 0) {
        println(s"[FP-HYDRATE-RESTORE] driver restored shuffle=$shuffleId count=$restored complete=$nowComplete")
      }
      RestoreShuffleResponse(restored, nowComplete)
    }

    override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
      case RegisterPeerEndpoint(execId, ref) =>
        peerRefs.put(execId, ref)
        context.reply(true)

      case req: RelocateShuffleRequest =>
        val resp = handleRelocate(req)
        context.reply(resp)

      case RestoreShuffleRequest(shuffleId) =>
        context.reply(handleRestoreShuffle(shuffleId))

      case RecordMapStatus(sid, idx, ms) =>
        if (ms != null) {
          val execId = if (ms.location != null) ms.location.executorId else ""
          savedStatuses.put((sid, idx), (ms, execId))
        }
        context.reply(true)
    }

    def handleRelocate(req: RelocateShuffleRequest): RelocateShuffleResponse = {
      FlashpointDurableShuffleStore.markExecutorDead(req.deadExecutorId)
      val key = s"${req.shuffleId}:${req.mapId}:${req.mapIndex}"

      val already = relocatedPeers.get(key)
      if (already != null && !FlashpointDurableShuffleStore.isExecutorDead(already.executorId)) {
        return RelocateShuffleResponse(hydrated = true, Some(already), "already-relocated")
      }

      val created = new CompletableFuture[RelocateShuffleResponse]()
      val existing = inFlightRelocations.putIfAbsent(key, created)
      if (existing != null) {
        return Try(existing.get(30L, TimeUnit.SECONDS)).getOrElse(
          RelocateShuffleResponse(hydrated = false, None, "concurrent-relocation-timeout")
        )
      }

      val result = try {
        val savedOpt = Option(savedStatuses.get((req.shuffleId, req.mapIndex))).map(_._1)
        val primary = executeSingleFlightRelocation(req, key, savedOpt)
        if (primary.hydrated) {
          val siblings = FlashpointMapStatusBridge.mapOutputsOnExecutor(req.shuffleId, req.deadExecutorId)
          siblings.foreach { case (sibMapId, sibIdx) =>
            if (sibIdx != req.mapIndex) {
              val sibKey = s"${req.shuffleId}:$sibMapId:$sibIdx"
              val sibSaved = Option(savedStatuses.get((req.shuffleId, sibIdx))).map(_._1)
              executeSingleFlightRelocation(
                RelocateShuffleRequest(req.shuffleId, sibMapId, sibIdx, req.deadExecutorId),
                sibKey,
                sibSaved
              )
            }
          }
        }
        primary
      } finally {
        inFlightRelocations.remove(key)
      }
      created.complete(result)
      result
    }

    private def executeSingleFlightRelocation(
        req: RelocateShuffleRequest,
        key: String,
        fallbackStatus: Option[MapStatus] = None
    ): RelocateShuffleResponse = {
      val candidates = FlashpointMapStatusBridge
        .liveWorkerBlockManagers(sc, req.deadExecutorId)
        .filter(bm => !FlashpointDurableShuffleStore.isExecutorDead(bm.executorId))
      val targetOpt = ConsistentHashRing.electPeer(req.shuffleId, req.mapId, candidates)
        .orElse(FlashpointMapStatusBridge.driverBlockManagerId)

      targetOpt match {
        case None =>
          RelocateShuffleResponse(hydrated = false, None, "no-live-peer-available")
        case Some(peerBm) =>
          val peerAck = Option(peerRefs.get(peerBm.executorId)) match {
            case Some(ref) =>
              Try(ref.askSync[HydrateShuffleAck](HydrateShuffleFiles(req.shuffleId, req.mapId), askTimeout))
                .getOrElse(HydrateShuffleAck(ok = false, "peer-rpc-failed"))
            case None =>
              hydrateLocally(currentAppId, conf, resolver, req.shuffleId, req.mapId)
          }
          if (!peerAck.ok) {
            println(s"[FP-HYDRATE-FAIL] shuffle=${req.shuffleId} map=${req.mapId} dead=${req.deadExecutorId} reason=${peerAck.detail}")
            RelocateShuffleResponse(hydrated = false, None, peerAck.detail)
          } else {
            FlashpointMapStatusBridge.relocateMapOutput(req.shuffleId, req.mapId, req.mapIndex, peerBm, fallbackStatus)
            relocatedPeers.put(key, peerBm)
            println(
              s"[FP-HYDRATE] relocated shuffle=${req.shuffleId} map=${req.mapId} dead=${req.deadExecutorId} -> peer=${peerBm.executorId} (${peerAck.detail})"
            )
            RelocateShuffleResponse(hydrated = true, Some(peerBm), "peer-hydrated")
          }
      }
    }

    private def hydrateLocally(
        appId: String,
        conf: SparkConf,
        resolver: IndexShuffleBlockResolver,
        shuffleId: Int,
        mapId: Long
    ): HydrateShuffleAck = {
      val graceMs = conf.getLong("spark.flashpoint.shuffle.gracePollMs", 1500L)
      FlashpointDurableShuffleStore.awaitAndFetchDurableFiles(conf, appId, shuffleId, mapId, graceMs) match {
        case None =>
          HydrateShuffleAck(ok = false, "durable-404")
        case Some((dataBytes, indexBytes)) =>
          val (dFile, iFile) = FlashpointMapStatusBridge.writeHydratedShuffleFiles(
            resolver, shuffleId, mapId, dataBytes, indexBytes
          )
          NvmeSpaceArbiter.markShuffleDurable(
            FlashpointDurableShuffleStore.segmentKey(shuffleId, mapId),
            Seq(dFile, iFile)
          )
          HydrateShuffleAck(ok = true, "hydrated-local")
      }
    }
  }

  /** Executor RPC endpoint that pulls lost map files from object store onto local NVMe once. */
  final class FlashpointPeerHydrationEndpoint(
      override val rpcEnv: RpcEnv,
      conf: SparkConf,
      resolver: IndexShuffleBlockResolver
  ) extends RpcEndpoint {

    override def receiveAndReply(context: RpcCallContext): PartialFunction[Any, Unit] = {
      case HydrateShuffleFiles(shuffleId, mapId) =>
        val graceMs = conf.getLong("spark.flashpoint.shuffle.gracePollMs", 1500L)
        val appId = FlashpointDurableShuffleStore.resolveAppId(conf)
        val ack = FlashpointDurableShuffleStore.awaitAndFetchDurableFiles(conf, appId, shuffleId, mapId, graceMs) match {
          case None =>
            HydrateShuffleAck(ok = false, "durable-404")
          case Some((dataBytes, indexBytes)) =>
            val (dFile, iFile) = FlashpointMapStatusBridge.writeHydratedShuffleFiles(
              resolver, shuffleId, mapId, dataBytes, indexBytes
            )
            NvmeSpaceArbiter.markShuffleDurable(
              FlashpointDurableShuffleStore.segmentKey(shuffleId, mapId),
              Seq(dFile, iFile)
            )
            HydrateShuffleAck(ok = true, s"hydrated:${dFile.length()}")
        }
        context.reply(ack)
    }
  }

  object FlashpointShuffleRelocationClient {
    val EndpointName = "FlashpointShuffleRelocation"
    @volatile private var driverEndpointRef: RpcEndpointRef = _
    @volatile private var localRpcHandler: RelocateShuffleRequest => RelocateShuffleResponse = _
    @volatile private var localRestoreHandler: Int => RestoreShuffleResponse = _
    @volatile private var localRecordHandler: (Int, Int, MapStatus) => Unit = _

    def bindLocalDriver(endpoint: FlashpointRelocationDriverRpc, ref: RpcEndpointRef): Unit = {
      driverEndpointRef = ref
      localRpcHandler = endpoint.handleRelocate
      localRestoreHandler = endpoint.handleRestoreShuffle
      localRecordHandler = (sid, idx, ms) => ref.send(RecordMapStatus(sid, idx, ms))
    }

    def resolveDriverEndpoint(rpcEnv: RpcEnv, driverHost: String, driverPort: Int): RpcEndpointRef = {
      if (driverEndpointRef != null) return driverEndpointRef
      val ref = rpcEnv.setupEndpointRef(RpcAddress(driverHost, driverPort), EndpointName)
      driverEndpointRef = ref
      ref
    }

    def requestRelocation(conf: SparkConf, req: RelocateShuffleRequest): RelocateShuffleResponse = {
      if (localRpcHandler != null) return localRpcHandler(req)
      val ref = driverEndpointRef
      if (ref == null) {
        return RelocateShuffleResponse(hydrated = false, None, "no-driver-relocation-endpoint")
      }
      val timeout = Try(SparkEnv.get.rpcEnv.defaultLookupTimeout).getOrElse(RpcTimeout(conf, "spark.rpc.askTimeout", "30s"))
      Try(ref.askSync[RelocateShuffleResponse](req, timeout)).getOrElse(
        RelocateShuffleResponse(hydrated = false, None, "relocation-rpc-error")
      )
    }

    def recordMapStatus(conf: SparkConf, shuffleId: Int, mapIndex: Int, status: MapStatus): Unit = {
      if (status == null) return
      if (localRecordHandler != null) {
        localRecordHandler(shuffleId, mapIndex, status)
        return
      }
      val ref = driverEndpointRef
      if (ref != null) {
        val timeout = RpcTimeout(conf, "spark.flashpoint.shuffle.recordTimeout", "2s")
        Try(ref.askSync[Boolean](RecordMapStatus(shuffleId, mapIndex, status), timeout))
      }
    }

    def requestRestoreShuffle(conf: SparkConf, shuffleId: Int): RestoreShuffleResponse = {
      if (localRestoreHandler != null) return localRestoreHandler(shuffleId)
      val ref = driverEndpointRef
      if (ref == null) return RestoreShuffleResponse(0, complete = false)
      val timeout = Try(SparkEnv.get.rpcEnv.defaultLookupTimeout).getOrElse(RpcTimeout(conf, "spark.rpc.askTimeout", "30s"))
      Try(ref.askSync[RestoreShuffleResponse](RestoreShuffleRequest(shuffleId), timeout)).getOrElse(
        RestoreShuffleResponse(0, complete = false)
      )
    }
  }

  /** Shared durability + peer-hydration implementation for both Spark and Comet ShuffleManagers. */
  final class FlashpointHybridShuffleCore(
      val delegate: ShuffleManager,
      conf: SparkConf
  ) {

    val resolver: IndexShuffleBlockResolver = FlashpointMapStatusBridge.resolverFor(delegate)

    def registerShuffle[K, V, C](
        shuffleId: Int,
        dependency: ShuffleDependency[K, V, C]
    ): ShuffleHandle = delegate.registerShuffle(shuffleId, dependency)

    def getWriter[K, V](
        handle: ShuffleHandle,
        mapId: Long,
        context: TaskContext,
        metrics: ShuffleWriteMetricsReporter
    ): ShuffleWriter[K, V] = {
      val inner = delegate.getWriter[K, V](handle, mapId, context, metrics)
      new ShuffleWriter[K, V] {
        override def write(records: scala.collection.Iterator[scala.Product2[K, V]]): Unit =
          inner.write(records)

        override def getPartitionLengths(): Array[Long] = inner.getPartitionLengths()

        override def stop(success: Boolean): scala.Option[MapStatus] = {
          val status = inner.stop(success)
          if (!success) {
            FlashpointMapStatusBridge.sweepStaleTempFiles(resolver, handle.shuffleId, mapId)
          } else if (status.isDefined) {
            val activeConf = Option(SparkEnv.get).map(_.conf).getOrElse(conf)
            val appId = FlashpointDurableShuffleStore.resolveAppId(activeConf)
            FlashpointShuffleRelocationClient.recordMapStatus(
              activeConf,
              handle.shuffleId,
              context.partitionId(),
              status.get
            )
            FlashpointDurableShuffleStore.enqueueAsyncFlush(
              activeConf,
              appId,
              handle.shuffleId,
              mapId,
              resolver.getDataFile(handle.shuffleId, mapId),
              resolver.getIndexFile(handle.shuffleId, mapId, scala.None)
            )
          }
          status
        }
      }
    }

    def wrapReader[K, C](
        inner: ShuffleReader[K, C],
        handle: ShuffleHandle,
        startMapIndex: Int,
        endMapIndex: Int,
        startPartition: Int,
        endPartition: Int,
        context: TaskContext,
        metrics: ShuffleReadMetricsReporter
    ): ShuffleReader[K, C] = {
      new ShuffleReader[K, C] {
        override def read(): scala.collection.Iterator[scala.Product2[K, C]] =
          wrapReadIterator(
            inner, handle, startMapIndex, endMapIndex, startPartition, endPartition, context, metrics
          )
      }
    }

    def fetchDelegateReader[K, C](
        handle: ShuffleHandle,
        startMapIndex: Int,
        endMapIndex: Int,
        startPartition: Int,
        endPartition: Int,
        context: TaskContext,
        metrics: ShuffleReadMetricsReporter
    ): ShuffleReader[K, C] = {
      try {
        delegate.getReader[K, C](
          handle, startMapIndex, endMapIndex, startPartition, endPartition, context, metrics
        )
      } catch {
        case mfe: org.apache.spark.shuffle.MetadataFetchFailedException =>
          val resp = FlashpointShuffleRelocationClient.requestRestoreShuffle(conf, handle.shuffleId)
          if (resp.restored > 0 || resp.complete) {
            FlashpointMapStatusBridge.clearTaskFetchFailed(context)
            FlashpointMapStatusBridge.invalidateWorkerShuffleCache(handle.shuffleId)
            delegate.getReader[K, C](
              handle, startMapIndex, endMapIndex, startPartition, endPartition, context, metrics
            )
          } else {
            throw mfe
          }
      }
    }

    def getReader[K, C](
        handle: ShuffleHandle,
        startMapIndex: Int,
        endMapIndex: Int,
        startPartition: Int,
        endPartition: Int,
        context: TaskContext,
        metrics: ShuffleReadMetricsReporter
    ): ShuffleReader[K, C] = {
      val inner = fetchDelegateReader[K, C](
        handle, startMapIndex, endMapIndex, startPartition, endPartition, context, metrics
      )
      wrapReader(inner, handle, startMapIndex, endMapIndex, startPartition, endPartition, context, metrics)
    }

    def recoverFetchFailedBlock(
        ffe: FetchFailedException,
        context: TaskContext
    ): Either[FetchFailedException, (BlockManagerId, Int, Long, Int, Int, org.apache.spark.network.buffer.ManagedBuffer)] = {
      val fieldBm = classOf[FetchFailedException].getDeclaredField("bmAddress")
      val fieldShuf = classOf[FetchFailedException].getDeclaredField("shuffleId")
      val fieldMapId = classOf[FetchFailedException].getDeclaredField("mapId")
      val fieldMapIdx = classOf[FetchFailedException].getDeclaredField("mapIndex")
      val fieldRedId = classOf[FetchFailedException].getDeclaredField("reduceId")
      Seq(fieldBm, fieldShuf, fieldMapId, fieldMapIdx, fieldRedId).foreach(_.setAccessible(true))

      val deadBm = fieldBm.get(ffe).asInstanceOf[BlockManagerId]
      val shuffleId = fieldShuf.getInt(ffe)
      val mapId = fieldMapId.getLong(ffe)
      val mapIndex = fieldMapIdx.getInt(ffe)
      val reduceId = fieldRedId.getInt(ffe)

      val deadExec = if (deadBm != null) deadBm.executorId else "unknown"
      val resp = FlashpointShuffleRelocationClient.requestRelocation(
        conf,
        RelocateShuffleRequest(shuffleId, mapId, mapIndex, deadExec)
      )
      if (resp.hydrated && resp.peerBmId.isDefined) {
        val peerBm: BlockManagerId = resp.peerBmId.get
        FlashpointMapStatusBridge.clearTaskFetchFailed(context)
        FlashpointMapStatusBridge.fetchPeerOrLocalBlock(shuffleId, mapId, reduceId, peerBm) match {
          case Some(buf) =>
            println(s"[FP-HYDRATE-RECOVER] shuffle=$shuffleId map=$mapId reduce=$reduceId peer=${peerBm.executorId}")
            Right((deadBm, shuffleId, mapId, mapIndex, reduceId, buf))
          case None      => Left(ffe)
        }
      } else {
        Left(ffe)
      }
    }

    private def rethrowFetchFailed(orig: FetchFailedException): Nothing = {
      val fieldBm = classOf[FetchFailedException].getDeclaredField("bmAddress")
      val fieldShuf = classOf[FetchFailedException].getDeclaredField("shuffleId")
      val fieldMapId = classOf[FetchFailedException].getDeclaredField("mapId")
      val fieldMapIdx = classOf[FetchFailedException].getDeclaredField("mapIndex")
      val fieldRedId = classOf[FetchFailedException].getDeclaredField("reduceId")
      Seq(fieldBm, fieldShuf, fieldMapId, fieldMapIdx, fieldRedId).foreach(_.setAccessible(true))
      FlashpointMapStatusBridge.throwExactFetchFailed(
        fieldBm.get(orig).asInstanceOf[BlockManagerId],
        fieldShuf.getInt(orig),
        fieldMapId.getLong(orig),
        fieldMapIdx.getInt(orig),
        fieldRedId.getInt(orig),
        orig
      )
    }

    /** Frame-safe raw Arrow IPC stream wrapper for CometBlockStoreShuffleReader.
     *  If FetchFailed fires before any byte is delivered to Comet's Rust decoder,
     *  relocate + reopen the full multi-map Comet stream cleanly. If bytes were
     *  already delivered (potentially mid-Arrow-IPC frame), never splice a reset
     *  stream: clear FetchFailed on TaskContext and throw IOException so Spark
     *  retries only this single reduce task with zero map-stage recompute and
     *  zero Arrow IPC flatbuffer corruption.
     */
    def wrapRawStream[K, C](
        openStream: () => java.io.InputStream,
        reopenStream: () => java.io.InputStream,
        context: TaskContext
    ): java.io.InputStream = {
      var reopenAttempts = 0
      def recoverOrRetry(ffe: FetchFailedException, bytesDelivered: Long): java.io.InputStream = {
        recoverFetchFailedBlock(ffe, context) match {
          case Right((_, shuffleId, _, _, _, buf)) =>
            Try(buf.release())
            FlashpointMapStatusBridge.invalidateWorkerShuffleCache(shuffleId)
            if (bytesDelivered == 0L && reopenAttempts < 2) {
              reopenAttempts += 1
              println(s"[FP-COMET-RAW-REOPEN] shuffle=$shuffleId reopening full Comet raw stream (0 bytes delivered)")
              reopenStream()
            } else {
              println(
                s"[FP-COMET-RAW-RETRY-TASK] shuffle=$shuffleId bytes=$bytesDelivered " +
                  s"retrying single reduce task cleanly (no mid-frame splice)"
              )
              throw new java.io.IOException(
                s"Flashpoint relocated lost shuffle=$shuffleId Comet raw Arrow IPC blocks after " +
                  s"$bytesDelivered bytes; retrying single reduce task"
              )
            }
          case Left(orig) => rethrowFetchFailed(orig)
        }
      }

      var active: java.io.InputStream = try {
        openStream()
      } catch {
        case ffe: FetchFailedException => recoverOrRetry(ffe, bytesDelivered = 0L)
      }

      new java.io.InputStream {
        private var bytesDelivered = 0L
        private var eof = false

        override def read(): Int = {
          val b = new Array[Byte](1)
          val n = read(b, 0, 1)
          if (n <= 0) -1 else (b(0) & 0xff)
        }

        override def read(buf: Array[Byte], off: Int, len: Int): Int = {
          if (eof) return -1
          while (true) {
            try {
              val n = active.read(buf, off, len)
              if (n < 0) {
                eof = true
                return -1
              }
              bytesDelivered += n.toLong
              return n
            } catch {
              case ffe: FetchFailedException =>
                Try(active.close())
                active = recoverOrRetry(ffe, bytesDelivered)
            }
          }
          -1
        }

        override def close(): Unit = {
          Try(active.close())
        }
      }
    }

    def wrapReadIterator[K, C](
        inner: ShuffleReader[K, C],
        handle: ShuffleHandle,
        startMapIndex: Int,
        endMapIndex: Int,
        startPartition: Int,
        endPartition: Int,
        context: TaskContext,
        metrics: ShuffleReadMetricsReporter
    ): scala.collection.Iterator[scala.Product2[K, C]] = {
      def reopenOrRetryTask(ffe: FetchFailedException, emittedAny: Boolean): Iterator[Product2[K, C]] = {
        recoverFetchFailedBlock(ffe, context) match {
          case Right((_, shuffleId, _, _, _, buf)) =>
            Try(buf.release())
            FlashpointMapStatusBridge.invalidateWorkerShuffleCache(shuffleId)
            if (!emittedAny) {
              println(s"[FP-HYDRATE-REOPEN] shuffle=$shuffleId reopening reader cleanly (0 rows emitted)")
              fetchDelegateReader[K, C](
                handle, startMapIndex, endMapIndex, startPartition, endPartition, context, metrics
              ).read()
            } else {
              // Records were already yielded downstream; retry only this reduce task cleanly
              // (FetchFailed already cleared so DAGScheduler does NOT recompute the map stage).
              println(s"[FP-HYDRATE-RETRY-TASK] shuffle=$shuffleId retrying single reduce task cleanly")
              throw new java.io.IOException(
                s"Flashpoint relocated lost shuffle=$shuffleId blocks; retrying single reduce task"
              )
            }
          case Left(orig) => rethrowFetchFailed(orig)
        }
      }

      var activeIter: Iterator[Product2[K, C]] = try {
        inner.read()
      } catch {
        case ffe: FetchFailedException => reopenOrRetryTask(ffe, emittedAny = false)
      }
      new scala.collection.Iterator[scala.Product2[K, C]] {
        private var emittedAny = false

        override def hasNext: Boolean = {
          try {
            activeIter.hasNext
          } catch {
            case ffe: FetchFailedException =>
              activeIter = reopenOrRetryTask(ffe, emittedAny)
              activeIter.hasNext
          }
        }

        override def next(): scala.Product2[K, C] = {
          try {
            val elem = activeIter.next()
            emittedAny = true
            elem
          } catch {
            case ffe: FetchFailedException =>
              activeIter = reopenOrRetryTask(ffe, emittedAny)
              val elem = activeIter.next()
              emittedAny = true
              elem
          }
        }
      }
    }

    def unregisterShuffle(shuffleId: Int): Boolean = {
      val activeConf = Option(SparkEnv.get).map(_.conf).getOrElse(conf)
      val appId = FlashpointDurableShuffleStore.resolveAppId(activeConf)
      FlashpointDurableShuffleStore.asyncDeleteShuffle(activeConf, appId, shuffleId)
      delegate.unregisterShuffle(shuffleId)
    }

    def stop(): Unit = delegate.stop()
  }

  /** Wraps SortShuffleManager when Comet is not active. */
  final class FlashpointHybridShuffleManager(
      val delegate: ShuffleManager,
      conf: SparkConf
  ) extends ShuffleManager {

    private val core = new FlashpointHybridShuffleCore(delegate, conf)

    override def registerShuffle[K, V, C](
        shuffleId: Int,
        dependency: ShuffleDependency[K, V, C]
    ): ShuffleHandle = core.registerShuffle(shuffleId, dependency)

    override def getWriter[K, V](
        handle: ShuffleHandle,
        mapId: Long,
        context: TaskContext,
        metrics: ShuffleWriteMetricsReporter
    ): ShuffleWriter[K, V] = core.getWriter(handle, mapId, context, metrics)

    override def getReader[K, C](
        handle: ShuffleHandle,
        startMapIndex: Int,
        endMapIndex: Int,
        startPartition: Int,
        endPartition: Int,
        context: TaskContext,
        metrics: ShuffleReadMetricsReporter
    ): ShuffleReader[K, C] =
      core.getReader(handle, startMapIndex, endMapIndex, startPartition, endPartition, context, metrics)

    override def unregisterShuffle(shuffleId: Int): Boolean = core.unregisterShuffle(shuffleId)

    override def shuffleBlockResolver: ShuffleBlockResolver = core.resolver

    override def stop(): Unit = core.stop()
  }

  final class FlashpointShuffleDataIOImpl(conf: SparkConf) extends ShuffleDataIO {
    private val localDisk = new LocalDiskShuffleDataIO(conf)
    private val reliable = conf.getBoolean("spark.flashpoint.shuffle.reliable.enabled", true)
    private val localDriver = new LocalDiskShuffleDriverComponents()

    override def executor(): ShuffleExecutorComponents =
      localDisk.executor()

    override def driver(): ShuffleDriverComponents = new ShuffleDriverComponents {
      override def initializeApplication(): JMap[String, String] = {
        FlashpointDurableShuffleStore.configure(conf)
        localDriver.initializeApplication()
      }

      override def cleanupApplication(): Unit = localDriver.cleanupApplication()

      override def registerShuffle(shuffleId: Int): Unit = localDriver.registerShuffle(shuffleId)

      override def removeShuffle(shuffleId: Int, blocking: Boolean): Unit = {
        val activeConf = Try(SparkEnv.get.conf).getOrElse(conf)
        val appId = FlashpointDurableShuffleStore.resolveAppId(activeConf)
        FlashpointDurableShuffleStore.asyncDeleteShuffle(activeConf, appId, shuffleId)
        localDriver.removeShuffle(shuffleId, blocking)
      }

      override def supportsReliableStorage(): Boolean = reliable
    }
  }

  final class FlashpointNvmePluginImpl {
    private def ensureWrapped(conf: SparkConf, isDriver: Boolean): ShuffleManager = {
      FlashpointMapStatusBridge.ensureShuffleManagerWrapped(
        conf,
        isDriver,
        mgr => FlashpointMapStatusBridge.wrapPreferredManager(mgr, conf)
      )
    }

    def driverPlugin(): DriverPlugin = new DriverPlugin {
      override def init(sc: SparkContext, pluginContext: PluginContext): JMap[String, String] = {
        val conf = sc.getConf
        FlashpointDurableShuffleStore.configure(conf)
        ensureWrapped(conf, isDriver = true)
        val env = SparkEnv.get
        val endpoint = new FlashpointRelocationDriverRpc(env.rpcEnv, sc, conf)
        val ref = env.rpcEnv.setupEndpoint(FlashpointShuffleRelocationClient.EndpointName, endpoint)
        FlashpointShuffleRelocationClient.bindLocalDriver(endpoint, ref)
        sc.addSparkListener(new org.apache.spark.scheduler.SparkListener {
          override def onTaskEnd(ev: org.apache.spark.scheduler.SparkListenerTaskEnd): Unit = {
            if (ev.taskType == "ShuffleMapTask" && ev.reason == org.apache.spark.Success) {
              Try(endpoint.snapshotMapStatuses())
            }
          }

          override def onStageCompleted(ev: org.apache.spark.scheduler.SparkListenerStageCompleted): Unit = {
            Try(endpoint.snapshotMapStatuses())
          }

          override def onExecutorRemoved(ev: org.apache.spark.scheduler.SparkListenerExecutorRemoved): Unit = {
            Try(ref.send(ProactiveRelocateExecutor(ev.executorId)))
          }
        })
        java.util.Collections.emptyMap()
      }
    }

    def executorPlugin(): ExecutorPlugin = new ExecutorPlugin {
      override def init(pluginContext: PluginContext, extraConf: JMap[String, String]): Unit = {
        val env = SparkEnv.get
        if (env == null) return
        FlashpointDurableShuffleStore.configure(env.conf)
        val wrapped = ensureWrapped(env.conf, isDriver = false)
        val resolver = FlashpointMapStatusBridge.resolverFor(wrapped)
        val peerEndpoint = new FlashpointPeerHydrationEndpoint(env.rpcEnv, env.conf, resolver)
        val ref = env.rpcEnv.setupEndpoint(s"FlashpointPeer-${pluginContext.executorID()}", peerEndpoint)
        val driverHost = env.conf.get("spark.driver.host", "127.0.0.1")
        val driverPort = env.conf.getInt("spark.driver.port", 7078)
        val drvRef = FlashpointShuffleRelocationClient.resolveDriverEndpoint(env.rpcEnv, driverHost, driverPort)
        Try(drvRef.send(RegisterPeerEndpoint(pluginContext.executorID(), ref)))
      }

      override def onTaskStart(): Unit = {
        val env = SparkEnv.get
        if (env != null && env.shuffleManager != null) {
          ensureWrapped(env.conf, isDriver = false)
        }
      }
    }
  }
}
