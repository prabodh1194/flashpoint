package io.flashpoint

import java.io.File
import java.nio.file.Files
import java.util.Comparator
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import scala.util.Try

/** Durability tier for tracked NVMe shuffle artifacts. */
sealed trait ShuffleTierState
case object PinnedUnflushed extends ShuffleTierState
case object FlushedDurable extends ShuffleTierState

/** Tracks NVMe capacity across two prioritized buckets (Shuffle/Spill vs. Scan Cache).
 *  Halts scan-cache admission at 65% occupancy and evicts cold scan blocks before
 *  flushed-durable shuffle files at 75%, leaving unflushed shuffle segments pinned.
 */
object NvmeSpaceArbiter {
  val AdmissionStopPct: Double = 0.65
  val EvictTriggerPct: Double = 0.75
  val EvictTargetPct: Double = 0.50

  private final case class TrackedFile(file: File, bytes: Long, lastAccessNs: Long)

  private val pinnedShuffleLedger = new ConcurrentHashMap[String, java.lang.Long]()
  private val flushedShuffleFiles = new ConcurrentHashMap[String, TrackedFile]()
  private val scanCacheFiles = new ConcurrentHashMap[String, TrackedFile]()

  private val pinnedShuffleBytes = new AtomicLong(0L)
  private val flushedShuffleBytes = new AtomicLong(0L)
  private val scanCacheBytes = new AtomicLong(0L)
  private val evicting = new AtomicBoolean(false)

  @volatile private var syntheticCapacityOverride: Long = 0L

  def setCapacityOverrideForTest(bytes: Long): Unit =
    syntheticCapacityOverride = math.max(0L, bytes)

  def reset(): Unit = {
    pinnedShuffleLedger.clear()
    flushedShuffleFiles.clear()
    scanCacheFiles.clear()
    pinnedShuffleBytes.set(0L)
    flushedShuffleBytes.set(0L)
    scanCacheBytes.set(0L)
  }

  def stats(): (Long, Long, Long) =
    (pinnedShuffleBytes.get(), flushedShuffleBytes.get(), scanCacheBytes.get())

  private def keyFor(file: File): String = file.getAbsolutePath

  private def isDedicatedNvmeMount(anchor: File): Boolean =
    anchor != null && anchor.getAbsolutePath.startsWith("/mnt/nvme")

  def totalDiskBytes(anchor: File): Long = {
    if (syntheticCapacityOverride > 0L) return syntheticCapacityOverride
    val probe = existingAnchor(anchor)
    val total = probe.getTotalSpace
    if (total > 0L) total else 180L * 1024L * 1024L * 1024L
  }

  def occupiedRatio(anchor: File, pendingBytes: Long = 0L, budgetBytes: Long = 0L): Double = {
    val probe = existingAnchor(anchor)
    val tracked = pinnedShuffleBytes.get() + flushedShuffleBytes.get() + scanCacheBytes.get() + pendingBytes
    if (syntheticCapacityOverride > 0L) {
      return tracked.toDouble / syntheticCapacityOverride.toDouble
    }
    if (isDedicatedNvmeMount(anchor)) {
      val total = totalDiskBytes(anchor).toDouble
      val diskUsed = math.max(0L, total.toLong - probe.getUsableSpace)
      return math.max(tracked.toDouble, (diskUsed + pendingBytes).toDouble) / total
    }
    // On shared root filesystems (e.g., dev laptops or container overlays), gate against our budget
    // rather than host OS files, while keeping a hard 256 MiB usable-space floor.
    if (probe.getUsableSpace < pendingBytes + (256L * 1024L * 1024L)) return 1.0
    val effectiveCap = if (budgetBytes > 0L) (budgetBytes / AdmissionStopPct).toLong else totalDiskBytes(anchor)
    tracked.toDouble / math.max(1L, effectiveCap).toDouble
  }

  def markShufflePinned(segmentKey: String, bytes: Long): Unit = {
    val prev = pinnedShuffleLedger.put(segmentKey, java.lang.Long.valueOf(bytes))
    val prevLong = if (prev == null) 0L else prev.longValue()
    pinnedShuffleBytes.addAndGet(bytes - prevLong)
  }

  def markShuffleDurable(segmentKey: String, files: Seq[File]): Unit = {
    val prevPinned = pinnedShuffleLedger.remove(segmentKey)
    if (prevPinned != null) {
      pinnedShuffleBytes.addAndGet(-prevPinned.longValue())
    }
    val now = System.nanoTime()
    files.foreach { f =>
      if (f != null && f.isFile) {
        val len = f.length()
        val k = keyFor(f)
        val prev = flushedShuffleFiles.put(k, TrackedFile(f, len, now))
        val prevLen = if (prev == null) 0L else prev.bytes
        flushedShuffleBytes.addAndGet(len - prevLen)
      }
    }
  }

  def unpinShuffleSegment(segmentKey: String, localFiles: Seq[File]): Unit = {
    val prevPinned = pinnedShuffleLedger.remove(segmentKey)
    if (prevPinned != null) {
      pinnedShuffleBytes.addAndGet(-prevPinned.longValue())
    }
    localFiles.foreach { f =>
      if (f != null) {
        val removed = flushedShuffleFiles.remove(keyFor(f))
        if (removed != null) flushedShuffleBytes.addAndGet(-removed.bytes)
      }
    }
  }

  def registerScanFile(file: File, bytes: Long): Unit = {
    if (file == null || bytes <= 0L) return
    val k = keyFor(file)
    val entry = TrackedFile(file, bytes, System.nanoTime())
    val prev = scanCacheFiles.put(k, entry)
    val prevBytes = if (prev == null) 0L else prev.bytes
    scanCacheBytes.addAndGet(bytes - prevBytes)
  }

  def touchScanFile(file: File): Unit = {
    if (file == null) return
    val k = keyFor(file)
    val cur = scanCacheFiles.get(k)
    if (cur != null) {
      scanCacheFiles.put(k, cur.copy(lastAccessNs = System.nanoTime()))
    }
  }

  def tryAdmitScanBytes(anchor: File, pendingBytes: Long, maxScanBytes: Long): Boolean = {
    if (pendingBytes <= 0L) return false
    if (scanCacheBytes.get() + pendingBytes > maxScanBytes || occupiedRatio(anchor, pendingBytes, maxScanBytes) >= EvictTriggerPct) {
      evictUnderPressure(anchor, maxScanBytes)
    }
    if (occupiedRatio(anchor, pendingBytes, maxScanBytes) >= AdmissionStopPct) return false
    scanCacheBytes.get() + pendingBytes <= maxScanBytes
  }

  def evictUnderPressure(anchor: File, maxScanBytes: Long): Unit = {
    if (!evicting.compareAndSet(false, true)) return
    try {
      val needsEvict = occupiedRatio(anchor, 0L, maxScanBytes) >= EvictTriggerPct || scanCacheBytes.get() > maxScanBytes
      if (!needsEvict) return

      // Phase 1: Cold scan cache pages always evict before any durable shuffle data.
      evictMapToTarget(anchor, scanCacheFiles, scanCacheBytes, EvictTargetPct, maxScanBytes, maxScanBytes)

      // Phase 2: Only evict already-flushed shuffle segments when active spills still push disk >= 75%.
      if (occupiedRatio(anchor, 0L, maxScanBytes) >= EvictTriggerPct) {
        evictMapToTarget(anchor, flushedShuffleFiles, flushedShuffleBytes, EvictTargetPct, Long.MaxValue, maxScanBytes)
      }
    } finally {
      evicting.set(false)
    }
  }

  private def evictMapToTarget(
      anchor: File,
      registry: ConcurrentHashMap[String, TrackedFile],
      counter: AtomicLong,
      targetPct: Double,
      maxBucketBytes: Long,
      budgetBytes: Long
  ): Unit = {
    val entries = new java.util.ArrayList[TrackedFile](registry.values())
    entries.sort(Comparator.comparingLong[TrackedFile](_.lastAccessNs))
    var idx = 0
    while (idx < entries.size() && (occupiedRatio(anchor, 0L, budgetBytes) > targetPct || counter.get() > maxBucketBytes)) {
      val tf = entries.get(idx)
      if (registry.remove(keyFor(tf.file)) != null) {
        Try(Files.deleteIfExists(tf.file.toPath))
        counter.addAndGet(-tf.bytes)
      }
      idx += 1
    }
  }

  private def existingAnchor(file: File): File = {
    var cur = file
    while (cur != null && !cur.exists()) {
      cur = cur.getParentFile
    }
    if (cur == null) new File("/") else cur
  }
}
