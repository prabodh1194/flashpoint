# Native Apache Arrow, Parquet V2 & 2025-2026 Kernel Proofs ($0 Local)

All benchmarks below executed 100% locally (`$0` cloud spend) against real Hugging Face Ethereum Mainnet Parquet shards (`787,722` transactions × `256,807` distinct addresses) and the local `2,000,000`-row DuckDB FDN database using the compiled Rust release binary [`driver/native-engine/`](../driver/native-engine/Cargo.toml) (`arrow 60.2`, `parquet 60.2`, `adbc_driver_manager 0.25`, `memmap2`) and the updated Scala Spark 4.0.2 extension JAR [`driver/ext/`](../driver/ext/pom.xml).

## 1. Parquet Scan, LiquidCache (PVLDB'25) & Coalesced Sidecar Pread (2.6% Range Query, `16,765` / `787,722` Rows)

Query: `SELECT to_address, COUNT(*), SUM(gas) FROM eth_tx WHERE block_number BETWEEN 5541500 AND 5541650 GROUP BY to_address`

| Execution Path | Layout | Latency | Speedup vs Naive Parquet | Disk / I/O Footprint | SHA-256 Parity |
|---|---|---:|---:|---|---|
| Naive Parquet ZSTD -> flat UTF-8 Arrow | Unclustered | `171.49 ms` | `1.00×` | `54.53 MB` (`4 MiB` slabs) | `3adcac24724b` |
| Parquet V2 `PageIndex` `RowFilter` + `DictionaryArray<Int32>` agg | Unclustered | `52.01 ms` | **`3.30×`** | `1.43 MB` exact `pread` (**`38.10×`** less I/O) | `3adcac24724b` |
| **LiquidCache (`PVLDB'25`) FFOR + Dict NVMe `mmap` + Cascading Filter** | **Unclustered** | **`2.32 ms`** | **`73.92×`** | `16.83 MB` `.fpliquid` (**`9.8×`** < Arrow IPC), `632/770` blocks skipped | `3adcac24724b` |
| Naive Parquet ZSTD -> flat UTF-8 Arrow | Clustered (`ORDER BY block_number`) | `112.74 ms` | `1.00×` | `8.39 MB` (`4 MiB` slabs) | `3adcac24724b` |
| Parquet V2 `PageIndex` `RowFilter` + `DictionaryArray<Int32>` agg | Clustered (`ORDER BY block_number`) | **`4.61 ms`** | **`24.43×`** | `61.9 KB` exact `pread` (**`135.49×`** less I/O, `0.02 ms` `pread`) | `3adcac24724b` |
| **LiquidCache (`PVLDB'25`) FFOR + Dict NVMe `mmap` + Cascading Filter** | **Clustered** | **`1.40 ms`** | **`80.53×`** | `16.14 MB` `.fpliquid` (**`10.2×`** < Arrow IPC), `753/770` blocks skipped | `3adcac24724b` |

- **Coalesced `.fpsidecar` (`FPSIDEC1` binary NVMe index, `1.78 MB`):** Packs Parquet Thrift `FileMetaData` (`18.2 KB`), global int bounds (`5540485..5546196`, also read zero-Thrift by `ParquetDomainBounds` in `FlashpointLogicalRules.scala`), `13` per-row-group 64-byte-aligned Parquet `SplitBlockBloomFilter` bitsets, and `97` V2 `ColumnIndex`/`OffsetIndex` page byte ranges into one `mmap`-able file (`0.33–0.36 ms` `mmap` load).
- **SIMD `SplitBlockBloomFilter` negative point probe (`0xdeadbeef...01`):** **`1–2 µs`** total across all `13` row groups, pruning **`13/13` (`0/13` kept)** before reading any Parquet data page.

## 2. CWI 2026 Dictionary-Vector Hash Join (`787,722` `eth_tx` × `256,807` `eth_addrs`)

Query: `SELECT d.first_blk % 64, COUNT(*), SUM(t.gas + d.seen_cnt) FROM eth_tx t JOIN eth_addrs d ON t.to_address = d.addr GROUP BY 1`

| Join Path | Matches | Hash Probes | Probe Latency | Probe Speedup | Active Probe Working Set | SHA-256 Parity |
|---|---:|---:|---:|---:|---|---|
| Flat UTF-8 Hash Join (EDBT'26 L3-miss baseline) | `787,722` | `787,722` | `46.67 ms` | `1.00×` | `19.00 MB` full build hash table | `896bdee64a79` |
| **CWI 2026 `DictionaryArray<Int32>` Remap Hash Join** | **`787,722`** | **`365,478`** (**`2.16×`** fewer) | **`28.32 ms`** | **`1.65×`** | **`91.5 KB`** L1/L2 `u32` remap vector (**`208×`** smaller) | `896bdee64a79` |

## 3. Arrow IPC Frame-Aligned Durable Shuffle & Comet `readAsRawStream` Failover Fix (`#77`)

- **Scala Engine Fix ([`FlashpointCometHybridShuffleManager.scala`](../driver/ext/src/main/scala/io/flashpoint/FlashpointCometHybridShuffleManager.scala), [`FlashpointShuffleDurability.scala`](../driver/ext/src/main/scala/io/flashpoint/FlashpointShuffleDurability.scala)):**
  - Replaced broken mid-stream `recoverRawStream` splicing (which corrupted Comet's Rust Arrow IPC flatbuffer header and dropped maps `map_4..map_M` at EOF) with `wrapRawStream` (`bytesDelivered == 0` full multi-map reopen; `bytesDelivered > 0` clears `FetchFailed` on `TaskContext` and throws `IOException` to retry only that single reduce task with `max_stage_attempts = 1`).
  - Wired `core.fetchDelegateReader` into `FlashpointCometHybridShuffleManager.getReader` so pre-read `MetadataFetchFailedException` triggers `requestRestoreShuffle` recovery.
  - Verified live on a real 2-worker Spark 4.0.2 Standalone cluster with `CometShuffleManager` active under mid-query `SIGKILL` (`kill_offset_ms = 2172.3 ms`, `12` durable manifests, **`max_stage_attempts = 1`**, exact SHA-256 **`3431a1d8a9e5`**; note Maven's `comet-spark-spark4.0_2.13-1.2.0.jar` bundles Linux `.so` only, not macOS `darwin/aarch64/libcomet.dylib`).
- **Rust Arrow IPC Frame-Aligned Coalesced `mmap` Shuffle ([`shuffle_ipc.rs`](../driver/native-engine/src/shuffle_ipc.rs)):**
  - Materialized `787,722` real Ethereum rows (`165.43 MB`) across `4` coalesced `.arrow` mapper files (`(FPFR, map_idx, batch_seq, byte_len, crc32)` 20-byte frame headers) in `304.58 ms`.
  - Injected mid-frame worker crash truncation on `map_2` at byte `20,644,680`: reader detected the corrupt/truncated boundary at exact **`rewind_seq = 5`**, rewound cleanly to `batch_seq = 5` on the durable replica (`7` frames recovered, `0` duplicate rows, `0` dropped maps) in **`67.78 ms`** `mmap` read, matching bit-exact SHA-256 **`cf7183973cd7`**.

## 4. Zero-Copy Arrow C Data Interface (`FFI_ArrowArrayStream`) ADBC Scan (`#76` / `#80`)

Query: `SELECT customer_id, order_day, amount FROM orders WHERE order_day BETWEEN 15 AND 30 AND amount > 20.0` (`1,007,014` filtered rows from `/tmp/flashpoint-fdn-sim/fdn_source.duckdb`)

| Transfer Path | Rows | Latency | Speedup vs Row Fetch | Notes |
|---|---:|---:|---:|---|
| Python `fetchall()` (from `bench/local-fdn.md`) | `1,007,014` | `812.6 ms` | `1.0×` | Row-by-row Python object materialization |
| Python `adbc_driver_manager` (from `bench/local-fdn.md`) | `1,007,014` | `50.0 ms` | `16.3×` | C-API ADBC into PyArrow |
| **Rust Zero-Copy `FFI_ArrowArrayStream` (`adbc_ffi.rs` + `libduckdb.dylib`)** | **`1,007,014`** (`492` batches) | **`39.51 ms`** warm (`52.65 ms` cold) | **`20.6×`** | Zero Parquet staging, zero Python/JVM copies (`amount_sum = 110,960,964.00`, SHA `0c77dcdaccc1`) |

## 5. End-to-End Spark 4.0.2 SQL + Rust JNI DataSource V2 (`format("flashpoint-liquid")`)

Wired [`driver/native-engine/`](../driver/native-engine/src/kernels/jni_bridge.rs) (`libflashpoint_native.{dylib,so}`) directly into Spark 4.0.2 via [`FlashpointLiquidDataSource.scala`](../driver/ext/src/main/scala/io/flashpoint/liquid/FlashpointLiquidDataSource.scala) (`SupportsPushDownFilters` + `SupportsPushDownRequiredColumns` + `SupportsColumnarReads` + zero-copy `FlashpointUtf8Dictionary` into `OnHeapColumnVector`), verified locally via [`scripts/spark_liquid_v2_bench.py`](../scripts/spark_liquid_v2_bench.py):

| Spark 4.0.2 SQL Query (`787,722` `eth_tx` / `256,807` `eth_addrs`) | Stock Spark Parquet | Flashpoint Native V2 Cold | Flashpoint Native V2 Warm | Cold / Warm Speedup | SHA-256 Parity |
|---|---:|---:|---:|---:|---|
| **Q1 Range + Skewed Group-By** (`block_number BETWEEN 5542000 AND 5542150`) | `180.2 ms` | **`125.1 ms`** | **`86.4 ms`** | **`1.44×` / `2.09×`** | `1a68c7d1214f` |
| **Q2 2-Table Skewed Join** (`eth_tx JOIN eth_addrs ON to_address = addr`) | `1,252.4 ms` | **`849.8 ms`** | **`528.8 ms`** | **`1.47×` / `2.37×`** | `49e7ad275d21` |

## 6. Exact Local Reproduction Commands (`$0`)

```bash
cd driver/ext && mvn -q package
cd ../native-engine && cargo build --release
BIN=./build/release/flashpoint-native-engine
$BIN bench-shuffle /tmp/flashpoint-hf/eth_tx_spark.parquet /tmp/flashpoint-native-bench/shuffle
$BIN build-v2-sidecar /tmp/flashpoint-hf/eth_tx_spark.parquet /tmp/flashpoint-native-bench/eth_tx_v2.parquet to_address
$BIN bench-parquet /tmp/flashpoint-native-bench/eth_tx_v2.parquet /tmp/flashpoint-native-bench/eth_tx_v2.parquet.fpsidecar block_number to_address gas 5541500 5541650 0xdeadbeef00000000000000000000000000000001
$BIN bench-liquid /tmp/flashpoint-native-bench/eth_tx_sorted_v2.parquet /tmp/flashpoint-native-bench/eth_tx_sorted.fpliquid block_number to_address gas 5541500 5541650
$BIN bench-dict-join /tmp/flashpoint-native-bench/eth_tx_v2.parquet /tmp/flashpoint-hf/eth_addrs.parquet
$BIN bench-adbc /opt/homebrew/lib/libduckdb.dylib duckdb_adbc_init /tmp/flashpoint-fdn-sim/fdn_source.duckdb "SELECT customer_id, order_day, amount FROM orders WHERE order_day BETWEEN 15 AND 30 AND amount > 20.0"
```
