# Flashpoint Architecture & Ground-Truth Map

One-page orientation of what is built, what is wired end-to-end, and what is proven on live cloud vs `$0` local.

```
Client / React Console (web/)
  │ REST (:8080)
Gateway (gateway/, stateless FastAPI, DynamoDB/local state)
  ├── Warehouse lifecycle, RBAC/table ACLs, per-query metering, cost center
  ├── Plan Synthesizer (gateway/api/plans.py + gateway/planner/ast_rewriter.py)
  └── Fail-Closed Snowflake FDN Offload Router (gateway/planner/fdn_*.py)
  │ Spark Connect gRPC (:15002)
Spark 4.0.2 Driver + Spot Executors (driver/ext/ + driver/native-engine/)
  ├── Catalyst / Physical: EagerRangeAggRule -> RangePrefixAggExec (0-explode JNI)
  ├── DataSource V2 ("flashpoint-liquid"): 16K JNI cursor, .fplqcol NVMe cache,
  │   driver .fpsidecar Bloom/PageIndex pruning, V2 L3 DirectAgg pushdown
  └── Spot Durability: FlashpointShuffleDurability + CometHybridShuffleManager
```

## 1. Component Inventory

| Layer | Path | Status | What It Does |
|---|---|---|---|
| Control plane | `gateway/api/`, `gateway/application/`, `gateway/infrastructure/` | Wired e2e | Stateless FastAPI gateway, warehouse CRUD, RBAC/ACLs, metering, Spark UI `:4040` DAG extraction |
| FDN Offload Router | `gateway/planner/fdn_*.py` | Wired e2e | Fail-closed SQL allowlist (`Snowflake -> Spark`), DIIT `REFRESH_MODE = INCREMENTAL` DDL, `CANARY -> ACTIVE` mirror registry, `POST /warehouses/{name}/offload/{mirrors,plan}` |
| AST Plan Synth | `gateway/planner/ast_rewriter.py`, `gateway/api/plans.py` | Wired e2e | Schema-agnostic `sqlglot` SplitJoin + DuckDB counterexample fuzzer + SHA-256 verification + `#83` cold/warm/proof_steps telemetry |
| Spark Scala Ext | `driver/ext/src/main/scala/io/flashpoint/` | Wired e2e | `RangePrefixAggExec` (Rust JNI prefix-sum + sparse table), `EagerRangeAggRule`, `RangeBucketOptimizerRule`, `FlashpointLiquidDataSource` V2, Spot shuffle durability |
| Rust Native Lib | `driver/native-engine/src/` | Mixed (see below) | JNI `cdylib` (`libflashpoint_native.{dylib,so}`) + CLI benchmark binary (`flashpoint-native-engine`) |
| Console UI | `web/src/` | Wired e2e | Worksheet (`Run`, `Optimize Plan`, `Route FDN`), Query Profile DAG with `NATIVE` operator badges, PlanDiff autopsy, Warehouses, Data Explorer, Costs |
| Marketing / Docs | `docs/*.html`, `docs/facts.json` | Active (Track 3) | Public product site, case study, quickstart, deploy guides |

## 2. Rust Native Engine: Wired Into Spark vs Standalone CLI

| Capability | File | Wired Into Spark 4.0.2? |
|---|---|---|
| Streaming 16K-row Parquet V2 `RowFilter` + `.fplqcol` NVMe cache | `kernels/wire_encode.rs`, `kernels/liquid_col.rs`, `kernels/jni_bridge.rs` | **Yes** (`format("flashpoint-liquid")`, `openScan`/`nextBatch`/`closeScan` with `catch_unwind`) |
| Driver-planned `.fpsidecar` Bloom + PageIndex RG pruning | `parquet_io/range_plan.rs`, `parquet_io/sidecar.rs` | **Yes** (`planSidecarRgs` JNI in `planInputPartitions()` -> `0` tasks on negative Bloom, `with_row_groups`) |
| Spark V2 `SupportsPushDownAggregates` L3 Direct-Array `GROUP BY` | `range_idx/direct_pushdown.rs` | **Yes** (`evalDirectAgg` JNI -> `0` `HashAggregateExec` on single-file bounded `GROUP BY`) |
| FIRAS Prefix-Sum + Disjoint Sparse Table range aggregation | `range_idx/prefix_agg.rs` | **Yes** (`evalRangePrefixAgg` JNI inside `RangePrefixAggExec`, verified via `scripts/e2e_demo.py`) |
| Partition-based `HINT^m` raw range join | `range_idx/hint_join.rs` | Standalone CLI (`bench-hint`) |
| CWI 2026 `DictionaryArray` remap hash join | `kernels/dict_join.rs` | Standalone CLI (`bench-dict-join`) |
| Arrow IPC frame-aligned `mmap` shuffle + truncation rewind | `shuffle_ipc.rs` | Standalone CLI (`bench-shuffle`) |
| Zero-copy C-ABI `FFI_ArrowArrayStream` ADBC scan | `adbc_ffi.rs` | Standalone CLI (`bench-adbc`) |

## 3. Verification Ledger: Live Cloud vs `$0` Local

Never conflate the two tables below in external copy.

### Live 16-vCPU GCP Spot vs Snowflake (Cloud-Verified)
- **External Iceberg (`docs/facts.json`):** `2.78×–32.3×` faster cold and `26×–264×` cheaper vs Snowflake Small (`$4/hr`) on `280M`/`560M` Taxi, ClickBench `100M×105`, `41M` Taxi×Weather, and `14M` Flights×Weather.
- **Native `.snowflake.internal` FDN (`bench/cloud-phase2.md`):** On 16-vCPU parity, Flashpoint beat Snowflake Small on 3-way StackOverflow (`1.90s` vs `4.92s` cold; `1.23s` vs `1.97s` warm) and trailed on `B1`/`B4` scans (`2.67s–6.96s` vs `1.85s–2.01s`).
- **Spot `SIGKILL` survival (`bench/cloud-phase2.md`, `bench/arrow-parquet-native.md`):** Survived live `worker-2` `SIGKILL` (`max_stage_attempts=1`, `38–44` GCS manifests, exact SHA `793f533414ce`). Caveat: Linux Comet ran `CometHashAggregate` without `CometColumnarExchange`, so `wrapReadIterator` (not `wrapRawStream`) was exercised.

### `$0` Local Proofs (Built To Close the `B1`/`B4` Gaps — Awaiting Next Cloud Rerun)
- **`RangePrefixAggExec` (`bench/range-prefix-hint.md`):** On `787K` real ETH × `14,300` windows, `0` exploded rows; `188.9 ms` (`±5m`, `1.96×` vs `EagerRangeAgg`) and `174.2 ms` (`±30m`, `7.74×` vs `EagerRangeAgg`, flat `O(1)` vs window width).
- **Driver `.fpsidecar` + V2 L3 `DirectAgg` (`bench/range-prefix-hint.md`):** `0`-task negative Bloom (`1.85×–2.01×`), `68.8×` less I/O + `8.8×–25.5×` 16-stream `pread`, and `0`-`HashAggregate` `GROUP BY` (`1.72×–3.05×` vs Stock Spark).
- **Filter-agnostic `.fplqcol` (`bench/arrow-parquet-native.md`):** Unseen range `[5542000, 5542150]` accelerated `1.68×` with `0` new cache files created; `Int32` + `Long.MaxValue` edge case `2.11×`.
- **Full local product loop:** `python3 scripts/e2e_demo.py --exit` verifies Warehouse CRUD, Spark Connect, `RangePrefixAgg`, FDN Offload Router (`CANARY -> ACTIVE` + 6 fail-closed blocks), metering, RBAC, and table ACLs.

## 4. Open Roadmap Boundaries

| Area | Issues | Remaining Work |
|---|---|---|
| Live Snowflake FDN + 16-vCPU cloud rerun | `#75`, `#76` | Live DIIT refresh + 16-vCPU cloud rerun of `RangePrefixAggExec` + `.fpsidecar` + `DirectAgg` when cloud spend is approved |
| Native Comet shuffle `SIGKILL` | `#77` | Verify `CometColumnarExchange` (`shuffle.mode=native`) executor logs exercising `wrapRawStream` |
| Track A + multi-join AQE | `#78`, `#82` | Wire DBPlanBench physical-plan patches and true 3+ table bushy AQE re-ordering |
| Enterprise cloud canaries | `#79` | Live BigLake / STS prefix-scoped vended credentials |
| Public site & Case Study | `#83` | Update `docs/*.html` & `docs/facts.json` with cold/warm separation and honest 16-vCPU parity (Track 3) |
