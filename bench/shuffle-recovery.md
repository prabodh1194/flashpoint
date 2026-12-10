# Track B: True Mid-Query OS SIGKILL & Durable Shuffle Recovery (#77)

Executed on a **real 2-worker Spark 4.0.2 Standalone cluster** over `787,722` real HF Ethereum mainnet txs (`FlashpointShuffleDataIO` + `FlashpointNvmePlugin`).

| Metric | Measured Value |
|---|---|
| Clean Local Baseline Latency | **3005.6 ms** |
| Mid-Query `SIGKILL` Fired At | **+1689.6 ms** into active query (`kill -9` PID `90612`, exit `-9`, `3` manifests flushed) |
| Mid-Query `SIGKILL` Total Query Wall Time | **3852.0 ms** (completed inside same Spark job) |
| Total Durable Shuffle Manifests Written | **12** (`shuffle.manifest` files in `/tmp/flashpoint-sigkill-bench/durable-manifests`) |
| Max Stage Attempts Observed (Spark UI API) | **2** |
| Exact SHA-256 Parity (Clean vs Mid-Query `SIGKILL`) | `3431a1d8a9e5` (identical) |

