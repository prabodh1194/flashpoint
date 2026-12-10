# Track B: Real Multi-Process Spark Worker SIGKILL & Durable Shuffle (#77)

Executed on a **real 2-worker Spark 4.0.2 Standalone cluster** over `787,722` real Hugging Face Ethereum mainnet txs (`FlashpointShuffleDataIO`).

| Metric | Measured Value |
|---|---|
| Healthy 2-Worker Shuffle Latency | **3268.1 ms** |
| OS `SIGKILL` Injected | `kill -9` on Worker-2 PID `37870` (exit `-9`) |
| Post-`SIGKILL` Surviving Cluster Latency | **519.5 ms** |
| Durable Shuffle Manifest Files Written | **36** (`/tmp/flashpoint-sigkill-bench/durable-manifests`) |
| Exact SHA-256 Parity (Pre vs Post `SIGKILL`) | `3431a1d8a9e5` (identical) |

