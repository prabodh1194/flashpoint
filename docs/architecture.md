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
| AST Plan Synth | `gateway/planner/ast_rewriter.py`, `gateway/planner/patch_cost.py`, `gateway/planner/thermo/free_energy.py`, `gateway/api/plans.py` | Wired e2e | `DBPlanBench` physical-plan patch blueprints scored by Track B MinFlow $2N^2$ shuffle cost + **Gibbs Free-Energy & AGM Polymatroid (`F = E + T * H_AGM`)** + 50-row SQLite `NULL`/dup fuzzer (`<50 ms`) |
| Spark Scala Ext | `driver/ext/src/main/scala/io/flashpoint/` | Wired e2e | `AqoraLogicalBushyRule` (`injectRuntimeOptimizerRule`) + `AqoraBushyJoinOrderRule` (mid-flight star/bushy AQE rotation + `SMJ->BHJ/SHJ`), `RangePrefixAggExec` (FlashAttention Window-Broadcast L2-tiled JNI + driver-collect fallback), `FlashpointLiquidDataSource` V2, Spot shuffle durability |
| Rust Native Lib | `driver/native-engine/src/` | Mixed (see below) | JNI `cdylib` (`libflashpoint_native.{dylib,so}`) + CLI benchmark binary (`flashpoint-native-engine`) |
| Console UI | `web/src/` | Wired e2e | Worksheet (`Run`, `Optimize Plan`, `Route FDN`), Query Profile DAG with `NATIVE` operator badges, PlanDiff autopsy, Warehouses, Data Explorer, Costs |
| Marketing / Docs | `docs/*.html`, `docs/facts.json` | Active (Track 3) | Public product site, case study, quickstart, deploy guides |

## 2. Rust Native Engine: Wired Into Spark vs Standalone CLI

| Capability | File | Wired Into Spark 4.0.2? |
|---|---|---|
| Streaming 16K-row Parquet V2 `RowFilter` + `.fplqcol` NVMe cache | `kernels/wire_encode.rs`, `kernels/liquid_col.rs`, `kernels/jni_bridge.rs` | **Yes** (`format("flashpoint-liquid")`, `openScan`/`nextBatch`/`closeScan` with `catch_unwind`) |
| Driver-planned `.fpsidecar` Bloom + PageIndex RG pruning | `parquet_io/range_plan.rs`, `parquet_io/sidecar.rs` | **Yes** (`planSidecarRgs` JNI in `planInputPartitions()` -> `0` tasks on negative Bloom, `with_row_groups`) |
| Spark V2 `SupportsPushDownAggregates` L3 Direct-Array `GROUP BY` | `range_idx/direct_pushdown.rs` | **Yes** (`evalDirectAgg` JNI -> `0` `HashAggregateExec` on single-file bounded `GROUP BY`) |
| FIRAS Prefix-Sum + FlashAttention L2-Tiled Window-Broadcast | `range_idx/prefix_agg.rs`, `range_idx/prefix_jni.rs`, `physics/tiled_prefix.rs` | **Yes** (`evalShardWindowsTiled` zero-shuffle window-broadcast JNI + `buildPrefixIndex`/`queryPrefixIndex` fallback inside `RangePrefixAggExec`) |
| Admission-routed Physics/AI Kernels (SYA Semi-Join, LeCo+Hex20/32, DeepSeek-V3 MoE Skew Router) | `physics/router.rs`, `physics/sya_semijoin.rs`, `physics/leco_hex.rs`, `physics/moe_skew.rs` | Admission-routed Rust library + CLI (`bench-physics`, `bench/physics-kernels.md`) |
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
- **Multi-GB Scale (`bench/cloud-round2-mega.md`, `260M+` real rows on strict 16-vCPU Spot `$0.44/hr`):**
  - `100M` Polymarket × `4.05M` Markets × `627K` Wallets (`M1a`, SHA `f92feac56090`): `AqoraLogicalBushyRule` rotated `3.88 MB` wallets below `324.2 MB` markets (`bc=true`), beating Stock Spark `AQE=true` **`2.33×`** (`13.19s` warm / `17.97s` cold vs `30.68s`).
  - `113.05M` ETH × `17.78M` Addrs 3-way router skew (`M2a`, SHA `56cc4f384dc1`): **`2.32×`** faster than Stock Spark `AQE=true` (`17.69s` warm / `22.85s` cold vs `41.00s`); `113.05M` × `100K` `±30m` windows (`11.3T` virtual pairs, `M2b`): **`4.60s`** warm via `RangePrefixAggExec`.
  - `27.6M` StackOverflow 5-way cyclic graph (`M3`, SHA `4e332dbccb79`): `AqoraLogicalBushyRule` fired 4 live star+bushy rotations, beating Stock Spark `AQE=true` **`2.08×`** (`4.62s` warm / `5.62s` cold vs `9.59s`).
  - `113.05M` ETH Native Rust V2 across 51 shards (`M2c`): `.fpsidecar` unseen-range pruning **`1.79×`** (`542.7 ms` vs `973.2 ms`), V2 L3 `DirectAgg` **`3.38×`** warm (`217.8 ms` vs `737.1 ms`).
  - Honest tradeoff vs Native `.snowflake.internal` FDN: Snowflake `X-SMALL` / `SMALL` kept all 5 queries in-memory (`0 B` spill, `1.04s–4.66s` cold on `SMALL`), while Flashpoint 16-vCPU Spot over open GCS Parquet stayed **`30×–104×` cheaper per cold query** (`$0.0006–$0.0022` vs `$0.0667` SF `SMALL` 60s wakeup).
- **Cloud Round 3 `#85` Physics & Scale-Out (`bench/cloud-round3-physics.md`, `360M+` real rows on 32-vCPU Spot `$0.82/hr`):**
  - `#85` FlashAttention Window-Broadcast L2-Tiled `RangePrefixAggExec` (`evalShardWindowsTiled` JNI, `0` stream shuffle) crushed `M1b` (`100M` Polymarket × `50K` windows = `5T` pairs, SHA `dd3c74d4362a`) **`5.96×` cold / `6.18×` warm** at strict 16-vCPU parity (`31.95s / 27.52s -> 5.36s / 4.46s`) and **`2.79s` warm** on 32-vCPU Spot (`9.87×` vs Round 2 `driver_collect`), plus `M2b` (`113.05M` ETH × `100K` windows = `11.3T` pairs, SHA `aabe22285441`) down to **`3.98s` warm**.
  - On 32-vCPU Spot (`$0.82/hr`, `4.88×` cheaper/hr than SF `SMALL` `$4/hr`), beat Stock Spark `AQE=true` **`2.07×–2.20×`** across `M1a`/`M2a`/`M3` and **`1.67×–2.72×`** across 6 ClickBench `100M × 105` queries (`Q1..Q33`, exact SHA parity).
  - Server-grade Linux `x86_64` `10M`-row `bench-physics` on Xeon Ice Lake NVMe: `2.17×` L2-tiled prefix, `1.39×` SYA dict-bitset semi-join, `27.41×` `LeCo` + `2.10×` `Hex20`, and `1.57× -> 1.00×` DeepSeek-V3 MoE skew balance.
- **Live Linux `CometNativeShuffle` `SIGKILL` (`bench/cloud-blitz.md`):** Survived live mid-query `SIGKILL` of `worker-2` (`10.10.0.4`, executor `0`) with full native Comet operators (`CometNativeScan` + `CometExchange` + `CometNativeShuffle` + `CometSortMergeJoin`), triggering `[FP-HYDRATE-PROACTIVE] dead=0 relocating=28 map outputs` (`31` GCS manifests, `11.10s` vs clean `11.39s`, `max_stage_attempts=1`, exact SHA `d9d4da188801`).
- **Live GCP IAM STS Tenant Isolation (`bench/cloud-blitz.md`):** Real `sts.googleapis.com` `CredentialAccessBoundary` token scoped to `tenants/tenant_a/diit/` returned `HTTP 200` on Tenant A and `HTTP 403` on Tenant B.

### `$0` Local Proofs & End-to-End Verification
- **Full local product loop:** `python3 scripts/e2e_demo.py --exit` verifies Warehouse CRUD, Spark Connect, `#78` `BushyJoinOrderPatch` + MinFlow shuffle-cost + `<50 ms` fuzzer, `RangePrefixAgg`, FDN Offload Router (`CANARY -> ACTIVE` + 6 fail-closed blocks), metering, RBAC, and table ACLs.
- **Standalone Rust kernels (`bench/arrow-parquet-native.md`, `bench/range-prefix-hint.md`, `bench/physics-kernels.md`):** `HINT^m` raw range join, CWI `DictionaryArray` hash join, Arrow IPC CRC32 `mmap` shuffle rewind, C-ABI `FFI_ArrowArrayStream` ADBC scan, and all 5 admission-routed Physics & AI kernels (`PhysicsAdmissionRouter`, FlashAttention L2-tiled `RangePrefixAggExec`, SYA dict-bitset semi-join, `LeCo` + `Hex20/32` codecs, DeepSeek-V3 primal-dual skew router, and Gibbs Free-Energy planner).

## 4. Roadmap Status (`9/9` Issues Closed)

| Area | Issues | Status |
|---|---|---|
| Local `$0` Engine & UX Foundations | `#80`, `#81`, `#83` | Closed & verified |
| Track A Patch Blueprints + Mid-Flight AQE Bushy | `#78`, `#82` | Closed & verified locally + live on `260M+` cloud rows (`bench/cloud-round2-mega.md`) |
| Cloud FDN, 16-vCPU Rematch, Comet SIGKILL & STS | `#75`, `#76`, `#77`, `#79` | Closed & verified live on GCP + Snowflake (`bench/cloud-blitz.md`), torn down to `$0.00/hr` |
