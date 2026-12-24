# Physics & AI Adaptive Kernels — `$0` Local Benchmark Receipts (#85)

Verified locally at `$0` cloud spend on real Hugging Face Ethereum Mainnet Parquet shards (`hilbium/ethereum-transactions`) and Spark 4.0.2 (`local[4]`).

## 1. Spark 4.0.2 Window-Broadcast L2-Tiled `RangePrefixAggExec` (500K Unique Timestamps x 20K Windows)

| Mode | Cold (ms) | Warm (ms) | Speedup vs Driver-Collect | Rows | SHA-256 | Pre-Agg Shuffle |
|---|---:|---:|---:|---:|---|---|
| `driver_collect` (legacy pre-agg) | 2923.8 | 1059.2 | 1.00x | 20000 | `9434d8f6d5a4` | Yes (`HashAggregate` + `Exchange`) |
| `window_broadcast` (FlashAttention L2-tiled JNI) | 383.4 | 179.6 | **5.90x** | 20000 | `9434d8f6d5a4` | **No (0 stream shuffle)** |

- Adversarial `NULL` / `COUNT(*)` / `COUNT(col)` / `SUM` / `AVG` / `MIN` / `MAX` parity vs Stock Spark SQL: **EXACT SHA `897b26205d42`**.

## 2. Rust Native Physics & AI Kernels + Adversarial Admission Fallback Receipts

```text
PHYSICS_TILED_PREFIX rows=787722 wins=20000 global_ms=59.63 tiled_ms=59.12 speedup_x=1.01 overcap_fallback_admitted=false sha=ae080acfee79
PHYSICS_SYA_SEMIJOIN rows=787722 dim_keys=149 matched=331318 eager_probes=787722 sya_probes=366287 probe_reduction_x=2.2 eager_ms=44.23 sya_ms=25.47 plain_fallback_admitted=false sha=72f68c123f44
PHYSICS_LECO_HEX rows=787722 leco_blocks=444 int_ratio_x=26.36 noise_leco_admitted=false hex_sample=50000 utf8_bytes=2100000 packed_bytes=1000000 hex_ratio_x=2.10 to_addr_none_admitted=false eip55_fallback_admitted=false zero_gain_leco_admitted=false
PHYSICS_MOE_SKEW workers=16 hot_keys=16 hash_skew_x=1.55 moe_skew_x=1.00 uniform_fallback_admitted=false sha=cc63e8078239
```

## 3. Gibbs Free-Energy & AGM Polymatroid Plan Scorer (`gateway/planner/thermo/free_energy.py`)

- Small plan space (`<= 64`, exact enumeration): selected **`BroadcastBuildPatch`** (`exact_gibbs_enumeration: F=182.7ms (E=142.2ms, H_agm=0.9)`)
- Large plan space (`128` candidates, `mpemba_boltzmann_mcmc`): selected **`cand_0`** (`F=188.35ms`, explored `48` states)
