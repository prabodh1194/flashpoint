# ADR-0002: Unified NVMe Cache, Watermark Arbiter & Peer-Resilient Shuffle

- Status: Implemented & Live-Verified on 28-vCPU GCP Spot + 375 GB Local NVMe (`#74`, `#46`, `#5`)
- Related: [Benchmark Case Study](case-study.html#snowflake-iceberg), [Keynote Comparison](case-study.html#cs-keynote-bars)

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

## Live GCP Verification Results (`n2-standard-4` driver + `3x n2-standard-8` Spot NVMe, Comet 1.2.0)

- **ClickBench 100M x 105 (`sha: dfd27c2250eb`, 0.0 MB spill):** **`26.9s` cold** (`6.12x` faster than Snowflake Small `164.6s`) and **`17.9s` warm** (`1.77x` faster than Snowflake Small `31.7s`, `1.26x` faster than Snowflake X-Small `22.6s`).
- **560M NYC Taxi Corridor (`sha: 2407425893c9`, 509.54 MB shuffle, 0.0 MB spill):** **`38.6s` cold** (`3.16x` faster than Snowflake Small `122.1s`) and **`31.6s` warm** (beating Snowflake X-Small `39.4s` and matching Snowflake Small `30.6s` within `1.0s` at ~$0.49/hr vs $4.00/hr).
- **FineWeb Skew Join (`sha: 74c45458ec89`, 525.24 MB shuffle, 0.0 MB spill):** `87.8s` cold / `80.3s` warm.
- **Live Spot Preemption Test (`38,310,226` rows, `yellow_tripdata_2023`):** `30` durable `shuffle.manifest` segments committed to GCS -> killed `worker-2` executor (`SIGKILL`) + stopped `flashpoint-spark-worker` mid-reduce -> job completed cleanly at `attemptId=0` with exact row count (`38310226`) and sum (`1090383411.89`).
- **Comet `1.2.0` + Durable Shuffle Fix:** `FlashpointCometHybridShuffleManager` subclasses `CometShuffleManager` and `CometBlockStoreShuffleReader` directly so `CometSparkSessionExtensions`'s `instanceof CometShuffleManager` check passes without disabling native Comet operators or `CometNativeShuffle`.
