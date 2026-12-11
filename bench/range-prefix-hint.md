# FIRAS Prefix-Sum Range Aggregation, Partition-Based `HINT^m` & L3 Direct-Array `GROUP BY` ($0 Local Proof)

All benchmarks below ran at `$0` locally against the real Hugging Face Ethereum Mainnet Parquet shard (`787,722` transactions, `5,711` distinct block timestamps) using [`driver/native-engine/src/range_idx/`](../driver/native-engine/src/range_idx/) and Spark 4.0.2 with [`RangePrefixAggExec.scala`](../driver/ext/src/main/scala/io/flashpoint/RangePrefixAggExec.scala).

## 1. End-to-End Spark 4.0.2 `RangePrefixAggExec` (Rust JNI FIRAS Prefix-Sum + Disjoint Sparse Table, Zero Exploded Rows)

Replaces `Join(PreAgg, Windows)` + `Generate(Explode(Sequence(...)))` with a dedicated `BinaryExecNode` physical operator (`RangePrefixAggExec`) wired into Catalyst via `EagerRangeAggRule` + `RangePrefixAggStrategy`:
- Pre-aggregates the fact table by `block_timestamp` in parallel (`8.12M -> ~60K` distinct timestamps; `787K -> 5,711` locally).
- Broadcasts sorted timestamp arrays + prefix sums (`SUM_I64`, `SUM_F64`, non-null counts) + `O(K log K)` Sparse Tables (`O(1)` `MIN`/`MAX`) and answers every window `[lo, hi)` via Rust JNI `evalRangePrefixAgg` (`catch_unwind` guarded) with **`0` exploded join pairs**.
- Keeps Spark's outer `HashAggregateExec` intact above `RangePrefixAggExec` so non-unique `GROUP BY` keys (e.g., `GROUP BY hour(win_ts)`), `AVG`, `HAVING`, `ORDER BY`, and `NULL` semantics remain 100% SQL-exact.

Query: `SELECT w.win_id, COUNT(*), SUM(t.gas), AVG(t.gas), MIN(t.gas), MAX(t.gas) FROM eth_tx t JOIN wins w ON t.block_ts >= w.win_ts - INTERVAL <H> SECONDS AND t.block_ts < w.win_ts + INTERVAL <H> SECONDS GROUP BY w.win_id`

| Spark 4.0.2 Workload (`787,722` ETH) | `RangeBucket`-only (Explode) | `EagerRangeAgg + RangeBucket` | **`RangePrefixAggExec` (Parquet + Rust JNI, 0 Explode)** | `RangePrefixAggExec` + `.fplqcol` | Speedup vs `Eager` / `RangeBucket` | SHA-256 Parity |
|---|---:|---:|---:|---:|---:|---|
| **`B4_1440_5M`** (`1,440` wins × `±5m`) | `1,040.0 ms` | `247.6 ms` | **`189.7 ms`** (`346.3 ms` cold) | `229.4 ms` *(unfiltered full-scan JNI)* | **`1.31×` / `5.48×`** | `10d21569a75b` |
| **`B4_14K_5M`** (`14,300` wins × `±5m`) | *(explodes `156M` pairs)* | `390.6 ms` | **`201.9 ms`** (`207.4 ms` cold) | `271.4 ms` | **`1.93×`** | `253786bdced9` |
| **`B4_14K_30M`** (`14,300` wins × `±30m`) | *(explodes `924M` pairs)* | `1,412.8 ms` | **`192.5 ms`** (`221.1 ms` cold) | `273.9 ms` | **`7.34×`** *(flat `O(1)` vs window width!)* | `6793649a8369` |

### Adversarial Correctness Verification (`EXPLAIN` confirmed `RangePrefixAgg` with `0` `Generate`/`Explode`)

| Adversarial Test (`14,300` Windows) | Result | Rows | Warm Latency | SHA-256 Parity vs `EagerRangeAgg` |
|---|---|---:|---:|---|
| **`ADV_NULL_ALL6`** (`50%` `NULL` gas rows; all 6 aggs `COUNT(*)`, `COUNT(gas)`, `SUM`, `AVG`, `MIN`, `MAX`) | **PASS** | `11,032` | `189.4 ms` | `751a2b0a8dcb` |
| **`ADV_NON_UNIQUE_GRP`** (`GROUP BY hour(w.win_ts)` across `14,300` overlapping windows) | **PASS** | `20` | `143.1 ms` | `40bd7f418df3` |
| **`ADV_STRICT_BOUNDS`** (`>` lower bound and `<=` upper bound) | **PASS** | `11,042` | `145.6 ms` | `957acb2f80c9` |

*(Honest note on `.fplqcol` vs Spark Parquet above: on full unfiltered scans like `B4`, Spark's in-JVM Parquet reader feeds `HashAggregate` directly without crossing JNI, whereas `.fplqcol` wins on selective range predicates (`1.68×–2.11×` in `bench/arrow-parquet-native.md`).)*

## 2. Standalone Rust Kernel Proofs (`driver/native-engine/src/range_idx/`)

### 2a. FIRAS Prefix-Sum + Sparse Table vs 1D-Bin Explode (`bench-range-prefix`)

| Workload (`787,722` ETH × `14,300` Windows) | 1D-Bin Explode Pairs | 1D-Bin Latency | **FIRAS Prefix Pairs** | **FIRAS Prefix Latency** | Speedup | SHA-256 Parity |
|---|---:|---:|---:|---:|---:|---|
| `14,300` wins × `±5m` (`half_sec=300`) | `156,056,579` | `374.18 ms` | **`0`** | **`34.27 ms`** | **`10.92×`** | `c602383c1b00` |
| `14,300` wins × `±30m` (`half_sec=1800`) | `924,288,336` | `1,955.64 ms` | **`0`** | **`34.96 ms`** | **`55.94×`** | `59d050c8c3ee` |

### 2b. Partition-Based `HINT^m` (`m = 12`, EDBT'24 / SIGMOD'25) vs 1D-Bin Raw Range Join (`bench-hint`)

For un-aggregated raw range joins (where prefix-sum does not apply), `HINT^m` indexes intervals into binary-hierarchy interior/boundary partitions so interior matches skip timestamp comparisons completely:

| Workload (`787,722` ETH × `1,440` Windows) | 1D-Bin Comparisons | `HINT^m` Boundary Comparisons | `HINT^m` Zero-Cmp Interior Matches | 1D-Bin Latency | **`HINT^m` Latency** | Speedup | SHA-256 Parity |
|---|---:|---:|---:|---:|---:|---:|---|
| `1,440` wins × `±5m` | `15,714,347` | **`555,500`** (`28.3×` fewer) | **`7,593,306`** | `43.83 ms` | **`31.42 ms`** | **`1.40×`** | `d88c317dbe18` |
| `1,440` wins × `±30m` | `93,074,325` | **`559,545`** (`166.3×` fewer) | **`46,617,611`** | `96.46 ms` | **`54.79 ms`** | **`1.76×`** | `66e2aba52c9e` |

### 2c. Bit-Packed L3 Direct-Array `GROUP BY` vs `HashMap` (`bench-direct-agg`)

Bounded multi-column integer key packing `(block_delta 13-bit | receipt_status 2-bit | gas_bucket 7-bit = 22-bit, 2.92M slots)` on `10×` Ethereum (`7,877,220` rows, `61,929` groups):

| Aggregation Path | Rows | Groups | Latency | Speedup | SHA-256 Parity |
|---|---:|---:|---:|---:|---|
| `HashMap<usize, (u64, i64)>` | `7,877,220` | `61,929` | `127.28 ms` | `1.00×` | `61c169769e54` |
| **Bit-Packed Direct Array (`agg[packed_key]`)** | **`7,877,220`** | **`61,929`** | **`55.79 ms`** | **`2.28×`** | `61c169769e54` |

## 3. Driver-Planned Zero-RTT `.fpsidecar` Pruning + 16-Stream Parallel `pread` (Technique #2)

Wired [`range_plan.rs`](../driver/native-engine/src/parquet_io/range_plan.rs) (`planSidecarRgs` JNI, `catch_unwind` guarded) into `FlashpointLiquidScan.planInputPartitions()` ([`FlashpointLiquidDataSource.scala`](../driver/ext/src/main/scala/io/flashpoint/liquid/FlashpointLiquidDataSource.scala)) and `ParquetRecordBatchReaderBuilder::with_row_groups(...)` ([`wire_encode.rs`](../driver/native-engine/src/kernels/wire_encode.rs)).

### 3a. Standalone Driver `.fpsidecar` Coalesced Range Plan & 16-Stream Striped `pread` (`bench-sidecar-plan`)

| Dataset (`787,722` ETH, `13` Row Groups) | Driver Plan Time | Kept RGs | Coalesced Ranges | Exact Bytes vs `4 MiB` Slabs | Sequential `pread` | **16-Stream Striped `pread`** | Negative Bloom Plan (`0/13` RGs) |
|---|---:|---:|---:|---|---:|---:|---:|
| Clustered `eth_tx_sorted_v2.parquet` (`2.6%` range) | `3.65 ms` | `2/13` | `5` | `121.9 KB` vs `8.39 MB` (**`68.81×`** less I/O) | `0.767 ms` | **`0.087 ms` (`8.83×`)** | **`204 µs`** (`0/13` RGs) |
| Unclustered `eth_tx_v2.parquet` (`2.6%` range) | `3.19 ms` | `12/13` | `36` | `2.14 MB` vs `54.53 MB` (**`25.53×`** less I/O) | `5.252 ms` | **`0.206 ms` (`25.45×`)** | **`240 µs`** (`0/13` RGs) |

### 3b. End-to-End Spark 4.0.2 Driver `.fpsidecar` Pruning (`scripts/sidecar_direct_agg_bench.py`)

| Spark 4.0.2 Query (`eth_tx_sorted_v2.parquet` + `.fpsidecar`) | Stock Spark Parquet | **`flashpoint-liquid` + `.fpsidecar` Driver Plan** | Speedup | SHA-256 Parity |
|---|---:|---:|---:|---|
| **`SIDECAR_NEG_BLOOM`** (`to_address = '0xdeadbeef...01'`, `0` tasks launched!) | `78.7 ms` | **`39.2 ms`** *(0 executor tasks, 0 bytes read)* | **`2.01×`** | `994897baada5` |
| **`SIDECAR_POS_BLOOM`** (real 1-row rare Ethereum `to_address`) | `57.5 ms` | **`52.9 ms`** *(Bloom RG pruning + exact Spark check)* | **`1.09×`** | `5e7590aa5821` |
| **`SIDECAR_RANGE_2_6PCT`** (`block_number BETWEEN 5541500 AND 5541650`) | `117.2 ms` | **`83.3 ms`** *(`13 -> 2` RGs via `with_row_groups`)* | **`1.41×`** | `72e0d159acc3` |

## 4. End-to-End Spark V2 `SupportsPushDownAggregates` → Rust L3 Direct-Array `GROUP BY` (Technique #3)

Implemented Spark 4.0.2 `SupportsPushDownAggregates` in [`FlashpointLiquidDataSource.scala`](../driver/ext/src/main/scala/io/flashpoint/liquid/FlashpointLiquidDataSource.scala) backed by [`direct_pushdown.rs`](../driver/native-engine/src/range_idx/direct_pushdown.rs) (`evalDirectAgg` JNI): reads exact `(min, max)` bounds from `.fplqcol` block headers in `~2 µs`, packs bounded integer group keys (`<= 2^22` slots) into a flat L3-resident direct array (with automatic `HashMap` fallback for unbounded keys), and eliminates Spark's `HashAggregateExec` completely on single-file tables (`EXPLAIN` verified `DirectAgg(block_number,receipt_status)` with **`0` `HashAggregate`**).

| Spark 4.0.2 `GROUP BY` Query (`787,722` ETH) | Groups | Stock Spark Parquet | Liquid + Spark `HashAggregate` | **Rust L3 Direct-Array Pushdown (`0` `HashAggregate`)** | Speedup vs Stock / `HashAgg` | SHA-256 Parity |
|---|---:|---:|---:|---:|---:|---|
| **`DIRECT_AGG_FULL`** (`COUNT(*)`, `COUNT(gas)`, `SUM`, `MIN`, `MAX`) | `10,211` | `125.3 ms` | `137.0 ms` | **`60.0 ms`** | **`2.09×` / `2.28×`** | `142184ed1499` |
| **`DIRECT_AGG_FILTERED`** (`block_number BETWEEN 5541500 AND 5543500`) | `3,589` | `102.5 ms` | `89.5 ms` | **`34.1 ms`** | **`3.01×` / `2.63×`** | `744565257e58` |
| **`ADV_NULL_DIRECT_AGG`** (`NULL` group keys + all-`NULL` agg groups) | `364` | verified | verified | **`19.8 ms` (PASS)** | exact match | `adea9f4c98cc` |

## 5. Exact `$0` Local Reproduction Commands

```bash
cd driver/native-engine && cargo build --release
BIN=./build/release/flashpoint-native-engine
$BIN bench-range-prefix /tmp/flashpoint-hf/eth_tx_spark.parquet 14300 300
$BIN bench-range-prefix /tmp/flashpoint-hf/eth_tx_spark.parquet 14300 1800
$BIN bench-hint /tmp/flashpoint-hf/eth_tx_spark.parquet 1440 300
$BIN bench-hint /tmp/flashpoint-hf/eth_tx_spark.parquet 1440 1800
$BIN bench-direct-agg /tmp/flashpoint-hf/eth_tx_spark.parquet 10
$BIN bench-sidecar-plan /tmp/flashpoint-native-bench/eth_tx_sorted_v2.parquet /tmp/flashpoint-native-bench/eth_tx_sorted_v2.parquet.fpsidecar block_number 5541500 5541650 to_address 0xdeadbeef00000000000000000000000000000001
cd ../ext && mvn -q package
cd ../.. && uv --project gateway run python scripts/range_prefix_bench.py
uv --project gateway run python scripts/sidecar_direct_agg_bench.py
uv --project gateway run python scripts/spark_liquid_v2_bench.py
```
