package org.apache.spark

import java.io.{File, FileOutputStream, FilenameFilter, InputStream}
import java.util.concurrent.ConcurrentHashMap
import org.apache.spark.network.buffer.ManagedBuffer
import org.apache.spark.scheduler.MapStatus
import org.apache.spark.serializer.SerializerInstance
import org.apache.spark.shuffle.{FetchFailedException, IndexShuffleBlockResolver, ShuffleBlockResolver, ShuffleManager, ShuffleReadMetricsReporter}
import org.apache.spark.storage.{BlockManagerId, ShuffleBlockId}
import org.apache.spark.util.collection.OpenHashSet
import scala.collection.mutable.ArrayBuffer
import scala.util.Try

/** Package-private Spark 4.0.2 bridge exposing MapOutputTrackerMaster relocation,
 *  epoch invalidation, ShuffleManager swapping, and TaskContext FetchFailed resetting.
 */
object FlashpointMapStatusBridge {

  def currentShuffleManager: ShuffleManager = {
    val env = SparkEnv.get
    if (env != null) env.shuffleManager else null
  }

  def installShuffleManager(wrapper: ShuffleManager): Unit = {
    val env = SparkEnv.get
    if (env != null) {
      val settable = env.getClass.getDeclaredField("_shuffleManager")
      settable.setAccessible(true)
      settable.set(env, wrapper)
    }
  }

  def resolverFor(delegate: ShuffleManager): IndexShuffleBlockResolver = {
    val existing =
      if (delegate != null) {
        delegate.shuffleBlockResolver match {
          case r: IndexShuffleBlockResolver => r
          case _                            => buildFixedSpark4Resolver(SparkEnv.get.conf)
        }
      } else {
        buildFixedSpark4Resolver(SparkEnv.get.conf)
      }
    if (delegate != null) repairCometResolverIfNeeded(delegate, existing) else existing
  }

  def wrapPreferredManager(mgr: ShuffleManager, conf: SparkConf): ShuffleManager = {
    if (mgr.getClass.getName == "org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager") {
      Try {
        val cls = Class.forName("org.apache.spark.flashpoint.FlashpointCometHybridShuffleManager")
        cls.getConstructor(classOf[ShuffleManager], classOf[SparkConf]).newInstance(mgr, conf).asInstanceOf[ShuffleManager]
      }.getOrElse(new org.apache.spark.flashpoint.FlashpointHybridShuffleManager(mgr, conf))
    } else {
      new org.apache.spark.flashpoint.FlashpointHybridShuffleManager(mgr, conf)
    }
  }

  def ensureShuffleManagerWrapped(
      conf: SparkConf,
      isDriver: Boolean,
      wrapFn: ShuffleManager => ShuffleManager
  ): ShuffleManager = {
    val env = SparkEnv.get
    if (env == null) return null
    val cur = env.shuffleManager
    if (cur == null) {
      // DriverPlugin.init runs one line before SparkContext initializes _shuffleManager;
      // defer wrapping until SparkEnv.initializeShuffleManager populates it.
      null
    } else if (cur.getClass.getName == "org.apache.spark.flashpoint.FlashpointHybridShuffleManager" ||
               cur.getClass.getName == "org.apache.spark.flashpoint.FlashpointCometHybridShuffleManager") {
      cur
    } else {
      val w = wrapFn(cur)
      installShuffleManager(w)
      w
    }
  }

  def ensureWrappedIfInitialized(conf: SparkConf): Unit = {
    val env = SparkEnv.get
    if (env != null && env.shuffleManager != null) {
      ensureShuffleManagerWrapped(
        conf,
        isDriver = true,
        mgr => wrapPreferredManager(mgr, conf)
      )
    }
  }

  /** Patches Comet #7488 where IndexShuffleBlockResolver reflection initializes
   *  taskIdMapsForShuffle as null or un-synced emptyMap() on Spark 4.0.2.
   */
  private def repairCometResolverIfNeeded(
      delegate: ShuffleManager,
      resolver: IndexShuffleBlockResolver
  ): IndexShuffleBlockResolver = {
    Try {
      val mapField = classOf[IndexShuffleBlockResolver].getDeclaredField("taskIdMapsForShuffle")
      mapField.setAccessible(true)
      val cur = mapField.get(resolver)
      if (cur == null || cur.getClass.getName.contains("Unmodifiable") || cur.getClass.getName.contains("EmptyMap")) {
        val fixed = buildFixedSpark4Resolver(SparkEnv.get.conf)
        Try {
          val resolverField = delegate.getClass.getDeclaredField("shuffleBlockResolver")
          resolverField.setAccessible(true)
          resolverField.set(delegate, fixed)
        }
        fixed
      } else {
        resolver
      }
    }.getOrElse(resolver)
  }

  def buildFixedSpark4Resolver(conf: SparkConf): IndexShuffleBlockResolver = {
    val env = SparkEnv.get
    new IndexShuffleBlockResolver(
      conf,
      if (env != null) env.blockManager else null,
      new ConcurrentHashMap[Int, OpenHashSet[Long]]()
    )
  }

  def clearTaskFetchFailed(ctx: TaskContext): Unit = {
    ctx match {
      case impl: TaskContextImpl =>
        val field = classOf[TaskContextImpl].getDeclaredField("_fetchFailedException")
        field.setAccessible(true)
        field.set(impl, None)
      case _ => ()
    }
  }

  def liveWorkerBlockManagers(sc: SparkContext, excludeExecutorId: String): Seq[BlockManagerId] = {
    val env = SparkEnv.get
    if (env == null || env.blockManager == null) return Nil
    val master = env.blockManager.master
    val bmId = env.blockManager.blockManagerId
    val peers = Try(master.getPeers(bmId)).getOrElse(Seq.empty)
    val candidates = (peers :+ bmId).distinct
      .filter(id => id != null && id.executorId != excludeExecutorId && !id.isDriver)
    if (candidates.nonEmpty) candidates
    else (peers :+ bmId).distinct.filter(id => id != null && id.executorId != excludeExecutorId)
  }

  def driverBlockManagerId: Option[BlockManagerId] =
    Option(SparkEnv.get).flatMap(e => Option(e.blockManager)).map(_.blockManagerId)

  def mapOutputsOnExecutor(shuffleId: Int, executorId: String): Seq[(Long, Int)] = {
    val env = SparkEnv.get
    if (env == null) return Nil
    env.mapOutputTracker match {
      case master: MapOutputTrackerMaster =>
        master.shuffleStatuses.get(shuffleId) match {
          case None => Nil
          case Some(status) =>
            status.withMapStatuses { mapStatuses =>
              mapStatuses.zipWithIndex.collect {
                case (ms, idx) if ms != null && ms.location != null && ms.location.executorId == executorId =>
                  (ms.mapId, idx)
              }.toSeq
            }
        }
      case _ => Nil
    }
  }

  def allMapOutputsOnExecutor(executorId: String): Seq[(Int, Long, Int)] = {
    val env = SparkEnv.get
    if (env == null) return Nil
    env.mapOutputTracker match {
      case master: MapOutputTrackerMaster =>
        val out = ArrayBuffer.empty[(Int, Long, Int)]
        master.shuffleStatuses.foreach { case (shufId, status) =>
          status.withMapStatuses { mapStatuses =>
            mapStatuses.zipWithIndex.foreach {
              case (ms, idx) if ms != null && ms.location != null && ms.location.executorId == executorId =>
                out += ((shufId, ms.mapId, idx))
              case _ => ()
            }
          }
        }
        out.toSeq
      case _ => Nil
    }
  }

  def snapshotAllMapStatuses(): Seq[(Int, Int, MapStatus)] = {
    val env = SparkEnv.get
    if (env == null) return Nil
    env.mapOutputTracker match {
      case master: MapOutputTrackerMaster =>
        val out = ArrayBuffer.empty[(Int, Int, MapStatus)]
        master.shuffleStatuses.foreach { case (sid, st) =>
          st.withMapStatuses { arr =>
            arr.zipWithIndex.foreach {
              case (ms, idx) if ms != null => out += ((sid, idx, ms))
              case _                       => ()
            }
          }
        }
        out.toSeq
      case _ => Nil
    }
  }

  def missingMapIndices(shuffleId: Int): Seq[Int] = {
    val env = SparkEnv.get
    if (env == null) return Nil
    env.mapOutputTracker match {
      case master: MapOutputTrackerMaster =>
        master.shuffleStatuses.get(shuffleId) match {
          case None => Nil
          case Some(st) =>
            st.withMapStatuses { arr =>
              arr.zipWithIndex.collect { case (ms, idx) if ms == null => idx }.toSeq
            }
        }
      case _ => Nil
    }
  }

  def invalidateWorkerShuffleCache(shuffleId: Int): Unit = {
    val env = SparkEnv.get
    if (env == null) return
    env.mapOutputTracker match {
      case worker: MapOutputTrackerWorker =>
        worker.unregisterShuffle(shuffleId)
      case _ => ()
    }
  }

  def relocateMapOutput(
      shuffleId: Int,
      mapId: Long,
      mapIndex: Int,
      targetBmId: BlockManagerId,
      fallbackStatus: Option[MapStatus] = None
  ): Boolean = {
    val env = SparkEnv.get
    if (env == null) return false
    env.mapOutputTracker match {
      case master: MapOutputTrackerMaster =>
        master.shuffleStatuses.get(shuffleId) match {
          case None => false
          case Some(status) =>
            var needRegister: Option[MapStatus] = None
            val updated = status.withMapStatuses { mapStatuses =>
              if (mapIndex < 0 || mapIndex >= mapStatuses.length) false
              else {
                val ms: MapStatus = mapStatuses(mapIndex)
                if (ms != null) {
                  ms.updateLocation(targetBmId)
                  true
                } else {
                  fallbackStatus match {
                    case Some(saved) =>
                      saved.updateLocation(targetBmId)
                      needRegister = Some(saved)
                      true
                    case None => false
                  }
                }
              }
            }
            needRegister.foreach(saved => master.registerMapOutput(shuffleId, mapIndex, saved))
            if (updated) {
              status.invalidateSerializedMapOutputStatusCache()
              master.incrementEpoch()
            }
            updated
        }
      case _ => false
    }
  }

  def writeHydratedShuffleFiles(
      resolver: IndexShuffleBlockResolver,
      shuffleId: Int,
      mapId: Long,
      dataBytes: Array[Byte],
      indexBytes: Array[Byte]
  ): (File, File) = {
    val dataFile = resolver.getDataFile(shuffleId, mapId)
    val indexFile = resolver.getIndexFile(shuffleId, mapId, scala.None)
    if (dataFile.getParentFile != null) dataFile.getParentFile.mkdirs()
    writeAtomically(dataFile, dataBytes)
    writeAtomically(indexFile, indexBytes)
    (dataFile, indexFile)
  }

  def fetchPeerOrLocalBlock(
      shuffleId: Int,
      mapId: Long,
      reduceId: Int,
      peerBm: BlockManagerId
  ): Option[ManagedBuffer] = {
    val env = SparkEnv.get
    if (env == null || env.blockManager == null) return None
    val blockId = ShuffleBlockId(shuffleId, mapId, reduceId)
    val bm = env.blockManager
    if (peerBm == bm.blockManagerId) {
      Option(env.shuffleManager.shuffleBlockResolver.getBlockData(blockId, scala.None))
    } else {
      Option(
        bm.blockTransferService.fetchBlockSync(
          peerBm.host,
          peerBm.port,
          peerBm.executorId,
          blockId.toString,
          null
        )
      )
    }
  }

  def deserializeBlockRecords[K, C](
      dep: ShuffleDependency[K, _, C],
      blockId: ShuffleBlockId,
      buf: ManagedBuffer,
      readMetrics: ShuffleReadMetricsReporter
  ): Iterator[(K, C)] = {
    val env = SparkEnv.get
    val rawStream: InputStream = buf.createInputStream()
    val wrapped = env.serializerManager.wrapStream(blockId, rawStream)
    val serializerInstance: SerializerInstance = dep.serializer.newInstance()
    val kvStream = serializerInstance.deserializeStream(wrapped).asKeyValueIterator
    val out = ArrayBuffer.empty[(K, C)]
    try {
      while (kvStream.hasNext) {
        val (k, v) = kvStream.next()
        readMetrics.incRecordsRead(1L)
        out += ((k.asInstanceOf[K], v.asInstanceOf[C]))
      }
    } finally {
      Try(wrapped.close())
      Try(buf.release())
    }
    out.iterator
  }

  def throwExactFetchFailed(
      bm: BlockManagerId,
      shuffleId: Int,
      mapId: Long,
      mapIndex: Int,
      reduceId: Int,
      cause: Throwable
  ): Nothing = {
    val ffe = new FetchFailedException(bm, shuffleId, mapId, mapIndex, reduceId, cause)
    Option(TaskContext.get()).foreach(_.setFetchFailed(ffe))
    throw ffe
  }

  def sweepStaleTempFiles(resolver: IndexShuffleBlockResolver, shuffleId: Int, mapId: Long): Unit = {
    Try {
      val dataFile = resolver.getDataFile(shuffleId, mapId)
      val dir = dataFile.getParentFile
      if (dir != null && dir.isDirectory) {
        val prefix = s"shuffle_${shuffleId}_${mapId}_"
        val stale = dir.listFiles(new FilenameFilter {
          override def accept(d: File, name: String): Boolean =
            name.startsWith(prefix) && (name.endsWith(".tmp") || name.contains(".data.tmp") || name.contains(".index.tmp"))
        })
        if (stale != null) stale.foreach(_.delete())
      }
    }
  }

  private def writeAtomically(dest: File, bytes: Array[Byte]): Unit = {
    val tmp = new File(dest.getParentFile, s"${dest.getName}.hydrating.${Thread.currentThread().getId}")
    val fos = new FileOutputStream(tmp)
    try {
      fos.write(bytes)
    } finally {
      fos.close()
    }
    if (!tmp.renameTo(dest)) {
      java.nio.file.Files.copy(
        tmp.toPath,
        dest.toPath,
        java.nio.file.StandardCopyOption.REPLACE_EXISTING
      )
      tmp.delete()
    }
  }
}
