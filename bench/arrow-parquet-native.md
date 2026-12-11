# Native Apache Arrow, Parquet V2 & 2025-2026 Kernel Proofs ($0 Local + GCP Cloud)

All local benchmarks below executed at `$0` against real Hugging Face Ethereum Mainnet Parquet shards (`787,722` transactions × `256,807` distinct addresses) and the local `2,000,000`-row DuckDB FDN database using [`driver/native-engine/`](../driver/native-engine/Cargo.toml) (`arrow 60.2`, `parquet 60.2`, `adbc_driver_manager 0.25`, `memmap2`, `jni 0.21`) and [`driver/ext/`](../driver/ext/pom.xml).

## 1. Fair 3-Column Parquet Scan, LiquidCache (PVLDB'25) & Coalesced Sidecar Pread (2.6% Range Query, `16,765` / `787,722` Rows)

Query: `SELECT to_address, COUNT(*), SUM(gas) FROM eth_tx WHERE block_number BETWEEN 5541500 AND 5541650 GROUP BY to_address`
*(Both naive and optimized paths project the exact same 3 columns via `ProjectionMask`.)*

| Execution Path | Layout | Latency | Speedup vs 3-Col Naive Parquet | Disk / I/O Footprint | SHA-256 Parity |
|---|---|---:|---:|---|---|
| 3-Col Naive Parquet ZSTD -> flat UTF-8 Arrow | Unclustered | `61.15 ms` | `1.00×` | `54.53 MB` (`4 MiB` slabs) | `3adcac24724b` |
| Parquet V2 `PageIndex` `RowFilter` + `DictionaryArray<Int32>` agg | Unclustered | `56.14 ms` | `1.09×` *(unclustered pages overlap)* | `1.43 MB` exact `pread` (**`38.10×`** less I/O) | `3adcac24724b` |
| **LiquidCache (`PVLDB'25`) FFOR + Dict NVMe `mmap` + Cascading Filter** | **Unclustered** | **`2.32 ms`** | **`26.36×`** | `16.83 MB` `.fpliquid` (**`9.8×`** < Arrow IPC), `632/770` blocks skipped | `3adcac24724b` |
| 3-Col Naive Parquet ZSTD -> flat UTF-8 Arrow | Clustered (`ORDER BY block_number`) | `44.15 ms` | `1.00×` | `8.39 MB` (`4 MiB` slabs) | `3adcac24724b` |
| Parquet V2 `PageIndex` `RowFilter` + `DictionaryArray<Int32>` agg | Clustered (`ORDER BY block_number`) | **`4.51 ms`** | **`9.80×`** | `61.9 KB` exact `pread` (**`135.49×`** less I/O) | `3adcac24724b` |
| **LiquidCache (`PVLDB'25`) FFOR + Dict NVMe `mmap` + Cascading Filter** | **Clustered** | **`1.40 ms`** | **`31.54×`** | `16.14 MB` `.fpliquid` (**`10.2×`** < Arrow IPC), `753/770` blocks skipped | `3adcac24724b` |

- **Coalesced `.fpsidecar` (`FPSIDEC1` binary NVMe index, `1.78 MB`):** Packs Parquet Thrift `FileMetaData` (`18.2 KB`), global int bounds (`5540485..5546196`, also read zero-Thrift by `ParquetDomainBounds` in `FlashpointLogicalRules.scala`), `13` per-row-group 64-byte-aligned Parquet `SplitBlockBloomFilter` bitsets, and `97` V2 `ColumnIndex`/`OffsetIndex` page byte ranges into one `mmap`-able file.
- **SIMD `SplitBlockBloomFilter` negative point probe (`0xdeadbeef...01`):** **`2–3 µs`** total across all `13` row groups, pruning **`13/13` (`0/13` kept)** before reading any Parquet data page.

## 2. CWI 2026 Dictionary-Vector Hash Join (`787,722` `eth_tx` × `256,807` `eth_addrs`)

Query: `SELECT d.first_blk % 64, COUNT(*), SUM(t.gas + d.seen_cnt) FROM eth_tx t JOIN eth_addrs d ON t.to_address = d.addr GROUP BY 1`

| Join Path | Matches | Hash Probes | Probe Latency | Probe Speedup | Active Probe Working Set | SHA-256 Parity |
|---|---:|---:|---:|---:|---|---|
| Flat UTF-8 Hash Join (EDBT'26 L3-miss baseline) | `787,722` | `787,722` | `44.73 ms` | `1.00×` | `19.00 MB` full build hash table | `896bdee64a79` |
| **CWI 2026 `DictionaryArray<Int32>` Remap Hash Join** | **`787,722`** | **`365,478`** (**`2.16×`** fewer) | **`27.27 ms`** | **`1.64×`** | **`91.5 KB`** L1/L2 `u32` remap vector (**`208×`** smaller) | `896bdee64a79` |

## 3. Arrow IPC Frame-Aligned Durable Shuffle & Comet `readAsRawStream` Failover Fix (`#77`)

- **Scala Engine Fix ([`FlashpointCometHybridShuffleManager.scala`](../driver/ext/src/main/scala/io/flashpoint/FlashpointCometHybridShuffleManager.scala), [`FlashpointShuffleDurability.scala`](../driver/ext/src/main/scala/io/flashpoint/FlashpointShuffleDurability.scala)):**
  - Replaced mid-stream `recoverRawStream` splicing with `wrapRawStream` (full multi-map reopen when `bytesDelivered == 0`; single-reduce-task clean `IOException` retry with `FetchFailed` cleared after `> 0` bytes) and wired `core.fetchDelegateReader` into `getReader` for pre-read `MetadataFetchFailedException` recovery.
  - Verified live on a 2-worker local Spark 4.0.2 Standalone cluster with `CometShuffleManager` active under mid-query `SIGKILL` (`kill_offset_ms = 2172.3 ms`, `12` durable manifests, **`max_stage_attempts = 1`**, exact SHA-256 **`3431a1d8a9e5`**; Maven's Comet 1.2.0 JAR bundles Linux `.so` only, not macOS `libcomet.dylib`).
- **Rust Arrow IPC Frame-Aligned Coalesced `mmap` Shuffle ([`shuffle_ipc.rs`](../driver/native-engine/src/shuffle_ipc.rs)):**
  - Materialized `787,722` real Ethereum rows (`165.43 MB`) across `4` coalesced `.arrow` mapper files (`(FPFR, map_idx, batch_seq, byte_len, crc32)` 20-byte frame headers).
  - Injected mid-frame truncation on `map_2` at byte `20,644,680`: reader detected exact **`rewind_seq = 5`**, rewound cleanly to `batch_seq = 5` on the durable replica (`7` frames recovered, `0` duplicates, `0` dropped maps) in **`67.78 ms`** `mmap` read, SHA-256 **`cf7183973cd7`**.

## 4. Zero-Copy Arrow C Data Interface (`FFI_ArrowArrayStream`) ADBC Scan (`#76` / `#80`)

Query: `SELECT customer_id, order_day, amount FROM orders WHERE order_day BETWEEN 15 AND 30 AND amount > 20.0` (`1,007,014` filtered rows from `/tmp/flashpoint-fdn-sim/fdn_source.duckdb`)

| Transfer Path | Rows | Latency | Speedup vs Row Fetch | Notes |
|---|---:|---:|---:|---|
| Python `fetchall()` (from `bench/local-fdn.md`) | `1,007,014` | `812.6 ms` | `1.0×` | Row-by-row Python object materialization |
| Python `adbc_driver_manager` (from `bench/local-fdn.md`) | `1,007,014` | `50.0 ms` | `16.3×` | C-API ADBC into PyArrow |
| **Rust Zero-Copy `FFI_ArrowArrayStream` (`adbc_ffi.rs` + `libduckdb.dylib`)** | **`1,007,014`** (`492` batches) | **`39.51 ms`** warm (`51.64 ms` cold) | **`20.6×`** | Zero Parquet staging, zero Python/JVM copies (`amount_sum = 110,960,964.00`, SHA `0c77dcdaccc1`) |

## 5. End-to-End Spark 4.0.2 SQL + Streaming 16K-Row Rust JNI DataSource V2 (`format("flashpoint-liquid")`)

Wired [`liquid_col.rs`](../driver/native-engine/src/kernels/liquid_col.rs) + [`wire_encode.rs`](../driver/native-engine/src/kernels/wire_encode.rs) + [`jni_bridge.rs`](../driver/native-engine/src/kernels/jni_bridge.rs) (`openScan`/`nextBatch`/`closeScan` 16,384-row streaming cursor with `catch_unwind`, per-1,024-row NULL bitmaps, atomic `<key>.tmp.<pid>.<seq>` writes, and typed `Int32`/`Int64`/`Timestamp(unit, tz)` `RowFilter`) into Spark 4.0.2 via [`FlashpointLiquidDataSource.scala`](../driver/ext/src/main/scala/io/flashpoint/liquid/FlashpointLiquidDataSource.scala).

**True Filter-Agnostic Unseen-Range Proof ([`scripts/spark_liquid_v2_bench.py`](../scripts/spark_liquid_v2_bench.py)):** Per-column `.fplqcol` files are keyed strictly by `(canonical_path, file_len, mtime_ns, col_name)` — never by query predicate. Warmup runs `[5541500, 5541650]`, then timed `Q1_UNSEEN_RANGE` runs a **brand-new unseen range `[5542000, 5542150]`** and hard-asserts `0` new cache files created:

| Local `$0` Spark 4.0.2 SQL Query (`787,722` `eth_tx` / `256,807` `eth_addrs`) | Stock Spark Parquet | Streaming Rust Parquet V2 JNI (`0` cache) | **Filter-Agnostic `.fplqcol` LiquidCache (UNSEEN range)** | Speedup (Parquet / Liquid) | SHA-256 Parity |
|---|---:|---:|---:|---:|---|
| **`Q1_UNSEEN_RANGE`** (`block_number BETWEEN 5542000 AND 5542150`) | `165.2 ms` | **`142.1 ms`** | **`87.7 ms`** | **`1.16×` / `1.88×`** | `1a68c7d1214f` |
| **`EDGE_INT32_MAX`** (`receipt_status = 1 AND block_number < Long.MaxValue`) | `226.3 ms` | **`102.7 ms`** | **`73.7 ms`** | **`2.20×` / `3.07×`** | `674b77610456` |
| **`Q2_JOIN`** (`eth_tx JOIN eth_addrs ON to_address = addr`) | `1,250.0 ms` | **`754.9 ms`** *(cold transcode)* | **`608.6 ms`** *(warm `.fplqcol`)* | **`1.66×` / `2.05×`** | `49e7ad275d21` |

## 6. `EagerRangeAggRule` Fix for `B4` (Verified `$0` Local on `787,722` ETH × `1,440` Minute Windows)

Added Yan & Larson (VLDB'95) **Eager Partial Aggregation** (`EagerRangeAggRule` in [`RangeBucketOptimizerRule.scala`](../driver/ext/src/main/scala/io/flashpoint/RangeBucketOptimizerRule.scala)) pushed below bounded temporal range joins — collapsing duplicate-timestamp fact rows (`~140` Ethereum txs/block) *before* the sliding-window range join explodes pairs, preserving `NULL`-safe semantics for `COUNT(*)`, `COUNT(col)`, `SUM`, `AVG`, `MIN`, `MAX` (fail-closed on `DISTINCT`, filtered aggregates, and `DecimalType`):

| Local `$0` Spark 4.0.2 `B4` Path (`787,722` ETH × `1,440` min windows) | Cold | Warm | Speedup vs RangeBucket-Only | SHA-256 Parity |
|---|---:|---:|---:|---|
| `RangeBucketOptimizerRule` only (previous GCP path) | `1,711.2 ms` | `1,294.4 ms` | `1.00×` | `bd0dcdd9c824` |
| **`EagerRangeAggRule` + `RangeBucketOptimizerRule` (Parquet)** | **`390.1 ms`** | **`230.2 ms`** | **`5.62×`–`6.12×`** | `bd0dcdd9c824` |
| **`EagerRangeAggRule` + `RangeBucketOptimizerRule` + `flashpoint-liquid` JNI** | **`329.0 ms`** | **`185.7 ms`** | **`6.97×`** (`17.7×` vs `3,285 ms` pre-fix Liquid `B4`) | `bd0dcdd9c824` |
| Adversarial `NULL`-gas guard (`COUNT(*)`, `COUNT(gas)`, `AVG`, `SUM`, `MIN`, `MAX`) | verified | verified | exact match | `a1686a0c3cda` |

## 7. Prior 16-vCPU Linux GCP Spot Cloud Run & Honest Caveats

Executed on a 4-node `us-central1-a` GCP Spot cluster (`16` vCPUs, torn down via `scripts/teardown-gcp.sh dev.tfvars` -> `0` VMs/disks/buckets) **before** replacing `.fpcol` with `.fplqcol` and adding `EagerRangeAggRule`:

- **`B1` (`8.12M` ETH × `240` hr, SHA `87990d5157ec`):** Comet 1.2.0 over **remote GCS** ran `9.41s` cold / `2.63s` warm; `flashpoint-liquid` over **pre-staged local NVMe** ran `2.78s` cold (local NVMe Parquet V2 `RowFilter` vs remote GCS — not apples-to-apples on network I/O) and `1.39s` warm *(caveat: pre-fix `.fpcol` cached post-filter slices, now replaced by filter-agnostic `.fplqcol` in Section 5)*.
- **Live Linux Comet 1.2.0 Mid-Query `SIGKILL` (`worker-2`, `#77`):** `Comet native library version 1.2.0 initialized` (`CometHashAggregate` active); `worker-2` killed after `13` fresh GCS manifests (`7.12s` before completion) -> completed in **`12.14s`** (vs `10.62s` clean), `38` GCS manifests, **`max_stage_attempts = 1`**, exact SHA **`793f533414ce`**. *(Honest caveat: `EXPLAIN` showed `CometHashAggregate` without `CometColumnarExchange`, so this run exercised `wrapReadIterator` under Linux Comet rather than `CometBlockStoreShuffleReader.readAsRawStream` -> `wrapRawStream`, which awaits a `shuffle.mode=native` `CometColumnarExchange` executor-log receipt.)*

## 8. Exact Local Reproduction Commands (`$0`)

```bash
cd driver/ext && mvn -q package
cd ../native-engine && cargo build --release
BIN=./build/release/flashpoint-native-engine
$BIN bench-shuffle /tmp/flashpoint-hf/eth_tx_spark.parquet /tmp/flashpoint-native-bench/shuffle
$BIN build-v2-sidecar /tmp/flashpoint-hf/eth_tx_spark.parquet /tmp/flashpoint-native-bench/eth_tx_v2.parquet to_address
$BIN bench-parquet /tmp/flashpoint-native-bench/eth_tx_sorted_v2.parquet /tmp/flashpoint-native-bench/eth_tx_sorted_v2.parquet.fpsidecar block_number to_address gas 5541500 5541650 0xdeadbeef00000000000000000000000000000001
$BIN bench-liquid /tmp/flashpoint-native-bench/eth_tx_sorted_v2.parquet /tmp/flashpoint-native-bench/eth_tx_sorted.fpliquid block_number to_address gas 5541500 5541650
$BIN bench-dict-join /tmp/flashpoint-native-bench/eth_tx_v2.parquet /tmp/flashpoint-hf/eth_addrs.parquet
$BIN bench-adbc /opt/homebrew/lib/libduckdb.dylib duckdb_adbc_init /tmp/flashpoint-fdn-sim/fdn_source.duckdb "SELECT customer_id, order_day, amount FROM orders WHERE order_day BETWEEN 15 AND 30 AND amount > 20.0"
uv --project gateway run python scripts/spark_liquid_v2_bench.py
```
