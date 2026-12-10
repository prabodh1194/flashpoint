# Mid-Flight AQE Stage-Feedback Re-Planner — Compiled Scala Rule (#82)

Executed in isolated JVMs on **real** Hugging Face Ethereum mainnet transactions (`787,722` rows, `11,079:1` skew) with `spark.sql.adaptive.enabled=true` on BOTH sides.

| Engine (`AQE=true`, warm JVM) | Latency (ms) | Speedup vs Stock AQE | Parity SHA-256 |
|---|---:|---:|---|
| Stock Spark 4.0.2 AQE (`skewJoin=true`) | 474.7 | 1.00x | `bcadf0ca58af` |
| Flashpoint `AqoraBushyJoinOrderRule` + `RuntimeBroadcastFilterRule` | 367.8 | **1.29x** | `bcadf0ca58af` |

