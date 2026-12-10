package org.apache.spark.flashpoint

import java.io.{IOException, InputStream}
import org.apache.spark.{ShuffleDependency, SparkConf, TaskContext}
import org.apache.spark.shuffle.{BaseShuffleHandle, FetchFailedException, IndexShuffleBlockResolver, ShuffleHandle, ShuffleManager, ShuffleReader, ShuffleReadMetricsReporter, ShuffleWriter, ShuffleWriteMetricsReporter}
import org.apache.spark.sql.comet.execution.shuffle.{CometBlockStoreShuffleReader, CometShuffleManager}

/** Extends CometShuffleManager directly so Comet 1.2.0 instanceof checks pass while
 *  preserving Flashpoint hybrid NVMe + GCS durable shuffle & peer hydration hooks.
 */
final class FlashpointCometHybridShuffleManager(
    val delegate: ShuffleManager,
    conf: SparkConf
) extends CometShuffleManager(conf) {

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
  ): ShuffleReader[K, C] = {
    val inner = delegate.getReader[K, C](
      handle, startMapIndex, endMapIndex, startPartition, endPartition, context, metrics
    )
    (inner, handle) match {
      case (cometInner: CometBlockStoreShuffleReader[K, C], b: BaseShuffleHandle[K @unchecked, _, C @unchecked]) =>
        new CometBlockStoreShuffleReader[K, C](b, Iterator.empty, context, metrics) {
          override def read(): scala.collection.Iterator[scala.Product2[K, C]] =
            core.wrapReadIterator(
              cometInner, handle, startMapIndex, endMapIndex, startPartition, endPartition, context, metrics
            )

          override def readAsRawStream(): InputStream = {
            val primary = try {
              cometInner.readAsRawStream()
            } catch {
              case ffe: FetchFailedException =>
                return core.recoverRawStream(ffe, context)
            }
            new InputStream {
              private var fallback: InputStream = null
              private var primaryDone = false

              override def read(): Int = {
                val b = new Array[Byte](1)
                val n = read(b, 0, 1)
                if (n <= 0) -1 else (b(0) & 0xff)
              }

              override def read(buf: Array[Byte], off: Int, len: Int): Int = {
                if (fallback != null) return fallback.read(buf, off, len)
                if (!primaryDone) {
                  try {
                    val n = primary.read(buf, off, len)
                    if (n < 0) primaryDone = true
                    return n
                  } catch {
                    case ffe: FetchFailedException =>
                      fallback = core.recoverRawStream(ffe, context)
                      return fallback.read(buf, off, len)
                  }
                }
                -1
              }

              override def close(): Unit = {
                try primary.close() catch { case _: IOException => () }
                if (fallback != null) try fallback.close() catch { case _: IOException => () }
              }
            }
          }
        }
      case _ =>
        core.wrapReader(inner, handle, startMapIndex, endMapIndex, startPartition, endPartition, context, metrics)
    }
  }

  override def unregisterShuffle(shuffleId: Int): Boolean = core.unregisterShuffle(shuffleId)

  override val shuffleBlockResolver: IndexShuffleBlockResolver = core.resolver

  override def stop(): Unit = core.stop()
}
