# Mid-Flight AQE Stage-Feedback Re-Planner (#82)

- Runtime stage histogram observed key skew ratio: **7200.4:1** (trigger `>100:1`).
- Exact SHA-256 parity across all 3 plans: `d85b55a4c2ec` (NULL-safe `LEFT ANTI JOIN` + `AVG` above `UNION ALL`).

| Execution Mode | Latency (ms) | Speedup vs Static | Parity SHA-256 |
|---|---:|---:|---|
| Static Catalyst (AQE off, autoBroadcast=-1) | 1053.3 | 1.00x | `d85b55a4c2ec` |
| Spark AQE Default (coalesce + skewJoin) | 643.8 | 1.64x | `d85b55a4c2ec` |
| Flashpoint AQORA Bushy + SplitJoin Broadcast | 763.3 | **1.38x** | `d85b55a4c2ec` |

