# ADR-0002: Consistent-Hash Ephemeral NVMe Columnar Cache for Warm Scans

- Status: Proposed (local Spark 4.0.2 prototype validated; scheduled for upcoming storage work)
- Related: [Benchmark Case Study](case-study.html#snowflake-iceberg), [3D Frontier](case-study.html#sf-3d-wrap)

## Context

On six GCS benchmarks comparing Flashpoint (Apache Spark 4.0.2 + DataFusion Comet) against Snowflake Apache Iceberg (`FLASHPOINT_BENCH_WH`, GCP `us-central1`):

- Cold object-store scans ran 2.0x to 32.3x faster on Flashpoint (`40.5s` vs `112.6s` on 280.64M Taxi, `61.9s` vs `122.1s` on 560M Taxi, `49.6s` vs `164.6s` on ClickBench, `3.1s` vs `62.6s` on 41.17M Range, `10.3s` vs `333.0s` on 14.06M Flights).
- Repeat warm non-range scans finished faster on Snowflake once its cache hit rate crossed 96% (`25.0s` vs `34.5s` on 280.64M, `30.6s` vs `54.0s` on 560M, `22.6s` X-Small vs `35.6s` on ClickBench).

Today `FlashpointCachedGcsFS` stores compressed Parquet byte ranges in `/dev/shm`. Each warm Spark run still pays Parquet footer reads, Snappy or Zstd decoding, UTF-8 string parsing, and full recomputation of repeated inner groups (`yellow_hourly`, `ref_hourly`), while Spark sends file splits to arbitrary workers.

## Papers behind the design

Four systems papers show how to match or beat Snowflake's warm local SSD reads on stateless Spot workers:

1. **Snowflake Elastic Warehouse (Vuppalapati et al., USENIX NSDI 2020):** Ephemeral local NVMe SSDs use consistent hashing over file names so splits land on the node holding cached pages. That design relies on local LRU eviction plus work stealing whenever nodes scale.
2. **Presto RaptorX (Meta, VLDB / PrestoCon 2021):** Combines soft-affinity consistent hashing with a four-part cache covering partition lists with open file footers, aligned local SSD blocks, and materialized fragment results.
3. **Databricks Photon & Disk Cache (Behm et al., ACM SIGMOD 2022):** Shows CPU Parquet decoding bottlenecks fast NVMe disks; asynchronously transcoding hot Parquet splits into lightweight columnar pages lets SIMD scans run near full disk speed (`>3 GB/s`).
4. **AnyBlob (Durner, Leis & Neumann, PVLDB 2023):** Pipelined range reads (`io_uring` / vectored GCS calls) keep cold reads ahead, while local NVMe column pinning removes repeated cloud roundtrips on warm runs.

## Proposed Flashpoint changes

We can close the warm SSD gap in four self-contained pieces inside `driver/ext/`:

- **Ephemeral NVMe column cache (`NvmeArrowBlockStore`):** Mount local scratch NVMe drives on Spot workers (`/mnt/nvme` via GCP Local SSD or AWS Fargate ephemeral storage) managed by async LRU eviction (`80%` cap). On a cold Parquet or Comet scan, projected columns are written asynchronously to NVMe as uncompressed or LZ4-framed Arrow IPC pages for zero-copy `mmap` reads on later runs.
- **Consistent-hash split scheduling (`ConsistentHashPartitionScheduler`):** Hash `(file_uri, row_group_id)` onto a ring of active executors and return Spark `PreferredLocation` hints so repeat runs hit cached worker disks near `98%` to `100%` of the time.
- **Canonical subtree and CTE cache (`CanonicalPlanSubtreeCache`):** Hash normalized inner Catalyst trees (`yellow_hourly`, `ref_hourly`) and pin verified grouped tables in `BroadcastStageCache` with NVMe backing. Our local Spark 4.0.2 test (`beat_snowflake_proto.py`) cut warm runtime by **1.52x** (`2,420.5 ms -> 1,594.4 ms`, hash `17cc33913e54`) even over OS-cached local NVMe.
- **Unlock Distinct and Comet pushdowns:** Lift the `!hasDistinct` block in `PlanGuards.isSafeDirectBuild` (supporting `ShuffledHashJoinExec` and `SortMergeJoinExec`) and allow `RuntimeBroadcastFilterRule` pushdowns on Comet scans. A compiled local rule (`WarmBeatExtension.scala`) flipped ClickBench-shaped joins from `4,932.2 ms` sort-merge to `3,643.9 ms` broadcast hash join with exact row parity.

## Consequences

SQL callers and S3/GCS bucket files stay unchanged. If a Spot worker dies, consistent hashing falls back to vectored GCS reads cleanly with exact `canonical_sha` parity, and new workers warm up organically without rebalancing cluster data.
