# Mid-Flight AQE Stage-Feedback Re-Planner — Compiled Scala Rule (#82)

Executed in isolated JVMs (**5-run median** after warmup) on real HF Ethereum mainnet txs (`787,722` rows, `11,079:1` skew) with `AQE=true` on BOTH sides.

- Verified Scala rule log: `[FP-AQORA] SMJ -> ShuffledHashJoin(BuildRight) left=21454261B right=48483B`
- Verified physical join operator: Stock `SortMergeJoin` -> Flashpoint `ShuffledHashJoin`

| Engine (`AQE=true`, 5-run median) | Median (ms) | Min–Max (ms) | Physical Join | Speedup | Parity SHA-256 |
|---|---:|---:|---|---:|---|
| Stock Spark 4.0.2 AQE (`skewJoin=true`) | 420.3 | 389.7–650.5 | `SortMergeJoin` | 1.00x | `bcadf0ca58af` |
| Flashpoint `AqoraBushyJoinOrderRule` | 324.0 | 296.3–397.9 | `ShuffledHashJoin` | **1.3x** | `bcadf0ca58af` |

