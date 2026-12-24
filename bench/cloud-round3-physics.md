# Cloud Round 3: `#85` Physics & AI Kernels + 32-vCPU Spot Scale-Out on `360M+` Real Public Rows (#86)

Executed on **2026-12-24** under explicit user authorization (`FLASHPOINT_ALLOW_CLOUD_SPEND=1`, `< ₹60` actual spend out of `₹1,000` wallet) on live GCP `us-central1-a` (`1× n2-highmem-8` driver + `3× n2-highmem-8` Spot workers = **`32` total vCPUs**, `256 GB` RAM, `3.0 TB` RAID-0 Local NVMe SSD, `~$0.82/hr` Spot compute — **`4.88×` cheaper/hr than Snowflake `SMALL` `$4.00/hr`** and **`2.44×` cheaper/hr than Snowflake `X-SMALL` `$2.00/hr`**, hitting the project's `CPUS_ALL_REGIONS = 32` global quota ceiling).

All GCP resources were destroyed immediately via `scripts/teardown-gcp.sh round3.tfvars` (`$0.00/hr` recurring). Zero Snowflake credits were spent in Round 3; unchanged `ETH 113M`, `StackOverflow 27.6M`, and `ClickBench 100M` digests were verified bit-for-bit against Round 1/2 recorded Snowflake Query IDs and Stock Spark `AQE=true`.

---

## 1. Datasets Staged (`360M+` Real Public Rows, `$0` Intra-Region Pull)

| Suite | Source | Exact Staged Row Counts |
|---|---|---|
| **Mega-Suite 1** | `SII-WANGZJ/Polymarket_data` (`2026-12-23` snapshot) | `poly_trades100m`: **100,000,000** · `poly_markets`: **6,615,706** · `poly_wallets`: **627,091** · `poly_wins50k`: **50,000** |
| **Mega-Suite 2** | `hilbium/ethereum-transactions` (140 days) | `eth100m`: **113,049,317** · `eth100m_addrs`: **17,775,644** · `eth100m_wins100k`: **100,000** (`+ 10M` NVMe sample) |
| **Mega-Suite 3** | `mikex86/stackoverflow-posts` (30 shards) | `so_questions`: **6,465,845** · `so_answers`: **18,453,309** · `so_users`: **2,671,371** |
| **Mega-Suite 4** | ClickBench (`hits.parquet`, `13.76 GB`) | `hits`: **99,997,497 × 105 cols** |

---

## 2. Tier 1 — Strict 16-vCPU Core Parity (`12` Worker Cores): `#85` FlashAttention Window-Broadcast L2-Tiled Rematch

Direct apples-to-apples test of `#85` (`evalShardWindowsTiled` JNI, `0` stream shuffle) vs legacy `driver_collect` (`HashAggregate` pre-agg shuffle + driver `executeCollect()`) on identical `12` executor cores (`16` total vCPUs):

| Workload | Legacy `driver_collect` Cold / Warm | `#85` `window_broadcast` (L2-Tiled JNI) Cold / Warm | `#85` Pure Algorithmic Speedup | Exact SHA-256 |
|---|---:|---:|---:|---|
| **M1b:** `100M` Polymarket × `50K` `±15m` (`5T` pairs) | `31,947.5 ms` / `27,520.7 ms` | **`5,360.4 ms` / `4,456.3 ms`** | **`5.96×` cold / `6.18×` warm** | `dd3c74d4362a` *(exact match)* |
| **M2b:** `113.05M` ETH × `100K` `±30m` (`11.3T` pairs) | `9,803.0 ms` / `6,874.8 ms` | **`6,325.4 ms` / `5,704.1 ms`** | **`1.55×` cold / `1.21×` warm** | `aabe22285441` *(matches R2 & SF)* |

16-vCPU parity join check on the same cluster:
- **M1a** (`100M` Poly × `6.62M` Mkts × `627K` Wallets): `20,789.4 ms` cold / `17,263.4 ms` warm (`2480c17ceea7`)
- **M2a** (`113.05M` ETH 3-Way Router Skew): `22,818.2 ms` cold / `21,765.9 ms` warm (`56cc4f384dc1`)
- **M3** (`27.6M` StackOverflow 5-Way Cyclic): `5,069.8 ms` cold / `3,940.5 ms` warm (`4e332dbccb79`)

---

## 3. Tier 2 — 32-vCPU Spot Scale-Out (`$0.82/hr` vs Stock Spark `32-vCPU` & Snowflake `SMALL` `$4.00/hr`)

### 3a. `260M+`-Row Mega-Suites (`M1a..M3`)

| Workload | Stock Spark 4.0.2 `AQE=true` (32 vCPU) | Flashpoint `#85` + `#82` (32 vCPU Spot `$0.82/hr`) Cold / Warm | Speedup vs Stock `AQE=true` | Cold Query Cost (FP vs SF `SMALL` `$0.0667` min) | Exact SHA-256 |
|---|---:|---:|---:|---|---|
| **M1a:** `100M` Poly × `6.62M` Mkts × `627K` Wallets | `32,081.0 ms` | **`18,937.6 ms` / `14,572.5 ms`** | **`1.69×` cold / `2.20×` warm** | `$0.0043` vs `$0.0667` (**`15×` cheaper**) | `2480c17ceea7` |
| **M1b:** `100M` Poly × `50K` `±15m` (`5T` pairs) | *(skipped quadratic BNLJ)* | **`4,388.9 ms` / `2,787.1 ms`** (`#85` L2-tiled JNI) | **`9.87×` vs R2 `driver_collect` warm** | `$0.0010` vs `$0.0667` (**`67×` cheaper**) | `dd3c74d4362a` |
| **M2a:** `113.05M` ETH × `17.78M` Addrs 3-Way | `23,888.4 ms` | **`12,025.1 ms` / `11,538.0 ms`** | **`1.99×` cold / `2.07×` warm** | `$0.0027` vs `$0.0667` (**`24×` cheaper**) | `56cc4f384dc1` |
| **M2b:** `113.05M` ETH × `100K` `±30m` (`11.3T` pairs) | *(skipped quadratic BNLJ)* | **`4,019.7 ms` / `3,977.2 ms`** (`#85` L2-tiled JNI) | **`1.73×` vs 16-vCPU `driver_collect`** | `$0.0009` vs `$0.0667` (**`73×` cheaper**) | `aabe22285441` |
| **M3:** `27.6M` StackOverflow 5-Way Cyclic | `7,877.4 ms` | **`4,204.0 ms` / `3,773.5 ms`** | **`1.87×` cold / `2.09×` warm** | `$0.0010` vs `$0.0667` (**`70×` cheaper**) | `4e332dbccb79` |

### 3b. ClickBench `100M × 105` (`13.76 GB` `hits.parquet`, 32 vCPU)

| Query | Stock Spark 4.0.2 `AQE=true` (32 vCPU) | Flashpoint 32-vCPU Spot (`$0.82/hr`) Cold / Warm | Warm Speedup vs Stock | Exact SHA-256 |
|---|---:|---:|---:|---|
| **Q01** (`COUNT(*)`) | `1,435.6 ms` | **`600.4 ms` / `568.5 ms`** | **`2.53×`** | `b1ebf7de9019` |
| **Q06** (`COUNT(DISTINCT UserID)`) | `4,791.1 ms` | **`2,330.2 ms` / `2,195.1 ms`** | **`2.18×`** | `a4a8c2df9d65` |
| **Q17** (`GROUP BY UserID, SearchPhrase`) | `7,118.8 ms` | **`3,016.5 ms` / `2,620.4 ms`** | **`2.72×`** | `f4020245431b` |
| **Q23** (`URL LIKE '%google%'` group-by) | `7,308.7 ms` | **`3,500.1 ms` / `2,807.2 ms`** | **`2.60×`** | `f44c905acb7b` |
| **Q29** (`REGEXP_REPLACE(Referer)`) | `22,150.6 ms` | **`14,139.2 ms` / `13,285.1 ms`** | **`1.67×`** | `bd92e665b55d` |
| **Q33** (`GROUP BY URL` top-10) | `11,058.4 ms` | **`5,470.5 ms` / `5,311.0 ms`** | **`2.08×`** | `d356db1bda71` |

---

## 4. Tier 3 — Server-Grade Linux `x86_64` `10,000,000`-Row `#85` Native Rust `bench-physics`

Executed directly on `n2-highmem-8` Xeon Ice Lake NVMe (`/usr/local/bin/flashpoint-native-engine bench-physics /mnt/nvme/r3/eth10m_sample.parquet`):

```text
PHYSICS_TILED_PREFIX rows=10000000 wins=20000 global_ms=1413.04 tiled_ms=650.11 speedup_x=2.17 overcap_fallback_admitted=false sha=37c03e5aef25
PHYSICS_SYA_SEMIJOIN rows=10000000 dim_keys=754 matched=3861547 eager_probes=10000000 sya_probes=5093812 probe_reduction_x=2.0 eager_ms=609.11 sya_ms=438.82 plain_fallback_admitted=false sha=8440e5aac747
PHYSICS_LECO_HEX rows=10000000 leco_blocks=4957 int_ratio_x=27.41 noise_leco_admitted=false hex_sample=50000 utf8_bytes=2100000 packed_bytes=1000000 hex_ratio_x=2.10 to_addr_none_admitted=false eip55_fallback_admitted=false zero_gain_leco_admitted=false
PHYSICS_MOE_SKEW workers=16 hot_keys=9 hash_skew_x=1.57 moe_skew_x=1.00 uniform_fallback_admitted=false sha=14bca49c6b70
```

- **L2-Tiled Prefix (`10M` unique ts × `20K` wins):** **`2.17×` faster** than global `10M`-row sparse table (`1,413.04 ms -> 650.11 ms`).
- **SYA Dict-Bitset Semi-Join (`10M` rows × `754` hot routers):** **`1.39×` faster**, `2.0×` fewer probes (`609.11 ms -> 438.82 ms`).
- **LeCo + Hex20 (`10M` rows):** **`27.41×`** adaptive integer compression (`4,957` LeCo blocks; noise falls back to `FoR`) + **`2.10×`** `[u8; 20]` on `from_address` (while `to_address` `"None"` rows & EIP-55 fall back losslessly).
- **DeepSeek-V3 Primal-Dual MoE Skew (`10M` rows, `16` workers):** collapses skew **`1.57× -> 1.00×`** with exact SHA `14bca49c6b70`.

---

## 5. Spend & Zero-Leak Teardown Verification
- **Actual GCP cluster runtime:** ~35 minutes at `~$0.82/hr` (`~$0.48` / **`~₹41`** out of `₹1,000` wallet; `$0` HF ingress with `enable_private_nat = false`; `$0` Snowflake spend).
- **Teardown:** `scripts/teardown-gcp.sh round3.tfvars` destroyed all resources (`0` GCE instances, `0` disks, `0` Flashpoint GCS buckets, `$0.00/hr` recurring).
