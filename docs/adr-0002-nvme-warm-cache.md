# ADR-0002: Unified NVMe Cache, Watermark Arbiter & Peer-Resilient Shuffle

- Status: Implemented (local Spark 4.0.2 end-to-end verified; wired for GCP Local SSD `#74`, `#46`, `#5`)
- Related: [Benchmark Case Study](case-study.html#snowflake-iceberg), [3D Frontier](case-study.html#sf-3d-wrap)

## Context

On six GCS benchmarks comparing Flashpoint (Apache Spark 4.0.2 + DataFusion Comet) against Snowflake Apache Iceberg (`FLASHPOINT_BENCH_WH`, GCP `us-central1`):

- Cold object-store scans ran 2.0x to 32.3x faster on Flashpoint (`40.5s` vs `112.6s` on 280.64M Taxi, `61.9s` vs `122.1s` on 560M Taxi, `49.6s` vs `164.6s` on ClickBench, `3.1s` vs `62.6s` on 41.17M Range, `10.3s` vs `333.0s` on 14.06M Flights).
- Repeat warm non-range scans finished faster on Snowflake once its cache hit rate crossed 96% (`25.0s` vs `34.5s` on 280.64M, `30.6s` vs `54.0s` on 560M, `22.6s` X-Small vs `35.6s` on ClickBench).
- `Comet 0.16.0` with `native_datafusion` reads `gs://` directly via Rust `object_store` (bypassing Hadoop `FileSystem` on worker scans), while GCP VMs lacked `scratch_disk` NVMe mounts and dropped map shuffle state upon Spot preemption.

## Architecture Implemented (`infra-gcp/` + `driver/ext/`)

1. **Local NVMe SSD Provisioning ([`compute_spark.tf`](../infra-gcp/compute_spark.tf), [`spark-init.sh`](../infra-gcp/spark-init.sh)):**
   - Attaches configurable Local SSD NVMe (`scratch_disk { interface = "NVME" }`, 375 GB/drive) on driver and Spot workers, formatted and mounted at `/mnt/nvme` with dedicated `/mnt/nvme/cache` (`<= 180 GiB` read cap) and `/mnt/nvme/shuffle` (`SPARK_LOCAL_DIRS` + `spark.local.dir`), `spark.locality.wait=200ms`, `spark.comet.maxTempDirectorySize=150g`, and integer `spark.comet.shuffle.native.writeBufferSize=8388608`.
2. **Peer-Resilient Lazy NVMe Shuffle Hydration ([`FlashpointShuffleDurability.scala`](../driver/ext/src/main/scala/io/flashpoint/FlashpointShuffleDurability.scala), [`FlashpointMapStatusBridge.scala`](../driver/ext/src/main/scala/org/apache/spark/FlashpointMapStatusBridge.scala)):**
   - `FlashpointShuffleDataIO` (`supportsReliableStorage() = true`) prevents `DAGScheduler` from wiping `MapOutputTrackerMaster` on sudden Spot preemption.
   - `FlashpointNvmePlugin` wraps `CometShuffleManager` / `SortShuffleManager` in-place while leaving the literal `spark.shuffle.manager` setting intact (`Comet #6199` safe), fixes Spark 4.0 `IndexShuffleBlockResolver` reflection (`Comet #7488`), and sweeps `*.tmp` shuffle leaks (`Comet #7594`).
   - Map commits asynchronously mirror `.data`/`.index` + `shuffle.manifest` (`DURABLE`) to object storage; upon Spot executor loss, single-flight Driver RPC elects a surviving peer via Jump Consistent Hash to hydrate the lost segment once onto peer NVMe and relocate `MapStatus` + bump tracker `epoch`, falling back to exact `FetchFailedException` on `404`.
3. **2-Tier NVMe Watermark Arbiter ([`NvmeSpaceArbiter.scala`](../driver/ext/src/main/scala/io/flashpoint/NvmeSpaceArbiter.scala)):**
   - Halts scan-cache admission at `65%` occupancy and runs priority eviction at `75% -> 50%` (cold scan blocks first, then already-durable shuffle segments), never evicting pinned unflushed shuffle/spill segments.
4. **Comet-Compatible NVMe Range Cache & Locality ([`FlashpointNvmeRangeProxy.scala`](../driver/ext/src/main/scala/io/flashpoint/FlashpointNvmeRangeProxy.scala), [`FlashpointCachedGcsFS.scala`](../driver/ext/src/main/scala/io/flashpoint/FlashpointCachedGcsFS.scala)):**
   - Runs `spark.comet.scan.impl=native_iceberg_compat` (`CometScanExec` over Hadoop `FlashpointCachedGcsFS`) so Spark preserves `FilePartition.preferredLocations` into `CometExecRDD` (`listLocatedStatus` + `getFileBlockLocations` Jump Consistent Hash) while reading warm `.rng` blocks via a 128-FD `FileChannel` pool and 64 MiB hot slice cache (`<= 256 KB` footers/dictionaries) on `/mnt/nvme/cache`.
   - Also runs a per-node loopback HTTP range proxy (`:18080`, 4 MiB aligned chunks, single-flight coalescing, automatic GCE metadata OAuth2 bearer forwarding, `FileChannel` `pread`) wired to `fs.s3a.endpoint=http://127.0.0.1:18080`.
   - Hardens `BroadcastStageCache.cacheKey` (`FlashpointPlanExtensions.scala`) with deterministic-expression guards, sorted leaf `inputFiles` + `partitionFilters` stamps, output schema nullability, and semantic `SQLConf` flags.
