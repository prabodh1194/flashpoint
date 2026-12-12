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
| FIRAS Prefix-Sum + Disjoint Sparse Table range aggregation | `range_idx/prefix_agg.rs`, `range_idx/prefix_jni.rs` | **Yes** (`buildPrefixIndex`/`queryPrefixIndex` cached-handle JNI inside `RangePrefixAggExec`, `SUM_F64` NaN guard, `rangePrefixMaxTimestamps` ceiling) |
| Partition-based `HINT^m` raw range join | `range_idx/hint_join.rs` | Standalone CLI (`bench-hint`) |
| CWI 2026 `DictionaryArray` remap hash join | `kernels/dict_join.rs` | Standalone CLI (`bench-dict-join`) |
| Arrow IPC frame-aligned `mmap` shuffle + truncation rewind | `shuffle_ipc.rs` | Standalone CLI (`bench-shuffle`) |
| Zero-copy C-ABI `FFI_ArrowArrayStream` ADBC scan | `adbc_ffi.rs` | Standalone CLI (`bench-adbc`) |

## 3. Verification Ledger: Live Cloud vs `$0` Local

Never conflate the two tables below in external copy.

### Live 16-vCPU GCP Spot vs Snowflake (Cloud-Verified)
- **External Iceberg (`docs/facts.json`):** `2.78×–32.3×` faster cold and `26×–264×` cheaper vs Snowflake Small (`$4/hr`) on `280M`/`560M` Taxi, ClickBench `100M×105`, `41M` Taxi×Weather, and `14M` Flights×Weather.
- **Native `.snowflake.internal` FDN 4-for-4 Sweep (`bench/cloud-blitz.md`):** On strict 16-vCPU parity with `RangePrefixAggExec` + Comet `1.2.0` + live Snowflake DIIT (`01c90452-...`), Flashpoint beat Native Snowflake FDN `SMALL` across all 4 workloads with exact SHA-256 parity: **`B1`** (`1.58s`/`1.08s` vs `1.85s`/`1.87s`), **`B2`** (`1.61s` vs `1.94s` warm), **`B3`** (`1.54s`/`1.20s` vs `4.92s`/`1.97s`), and **`B4`** (`1.12s`/`1.13s` vs `3.55s`/`2.01s`, **`5.21×`** faster than `RangeBucket`).
- **8.12M Linux `x86_64` Native Rust V2 (`bench/cloud-blitz.md`):** Unseen range `[5550000, 5551500]` after warming `[5545000, 5546500]` hit **`3.06×`** (`.fpsidecar` RG prune) and **`4.02×`** (`.fplqcol`, `596.4 ms` vs `2,399.1 ms`); negative Bloom `0`-task lookup hit **`3.11×`** (`173.8 ms`); V2 L3 `DirectAgg` (`103,951` groups, `0` `HashAggregate`) hit **`2.18×` cold / `2.72×` warm** (`713.0 ms` vs `1,938.9 ms`).
- **Multi-GB Scale (`bench/cloud-blitz.md`, honest tradeoffs):** On `28.25M` ETH (`565B` pairs) `RangePrefixAgg` beat `RangeBucket` `3.0×` (`3.54s` vs `10.60s`), and on `28.25M` ETH skew + `25M×4.05M` Polymarket Native SF FDN `SMALL` led latency in-RAM (`1.16s–1.36s` cold, `0` spill) while Flashpoint 16-vCPU Spot ran `3.87s–11.03s` over open GCS Parquet at **`66×–190×` lower cold-query cost** (`$0.00035–$0.0010` vs `$0.0667` SF 60s wakeup).
- **Live Linux `CometNativeShuffle` `SIGKILL` (`bench/cloud-blitz.md`):** Survived live mid-query `SIGKILL` of `worker-2` (`10.10.0.4`, executor `0`) with full native Comet operators (`CometNativeScan` + `CometExchange` + `CometNativeShuffle` + `CometSortMergeJoin`), triggering `[FP-HYDRATE-PROACTIVE] dead=0 relocating=28 map outputs` (`31` GCS manifests, `11.10s` vs clean `11.39s`, `max_stage_attempts=1`, exact SHA `d9d4da188801`).
- **Live GCP IAM STS Tenant Isolation (`bench/cloud-blitz.md`):** Real `sts.googleapis.com` `CredentialAccessBoundary` token scoped to `tenants/tenant_a/diit/` returned `HTTP 200` on Tenant A and `HTTP 403` on Tenant B.

### `$0` Local Proofs & End-to-End Verification
- **Full local product loop:** `python3 scripts/e2e_demo.py --exit` verifies Warehouse CRUD, Spark Connect, `RangePrefixAgg`, FDN Offload Router (`CANARY -> ACTIVE` + 6 fail-closed blocks), metering, RBAC, and table ACLs.
- **Standalone Rust kernels (`bench/arrow-parquet-native.md`, `bench/range-prefix-hint.md`):** `HINT^m` raw range join, CWI `DictionaryArray` hash join, Arrow IPC CRC32 `mmap` shuffle rewind, and C-ABI `FFI_ArrowArrayStream` ADBC scan.

## 4. Open Roadmap Boundaries

| Area | Issues | Remaining Work |
|---|---|---|
| Track A + multi-join AQE | `#78`, `#82` | Wire DBPlanBench physical-plan patches and true 3+ table bushy AQE re-ordering |
| Cloud-verified closures | `#75`, `#76`, `#77`, `#79` | Verified live on 16-vCPU GCP Spot + Snowflake (`bench/cloud-blitz.md`), torn down to `$0.00/hr` |
