# Pathological Real-World Torture Suite — $0 Local Shards (#81)

Auto-broadcast disabled (`spark.sql.autoBroadcastJoinThreshold=-1`) to expose real multi-GB join mechanics.

| Workload | Rewrite Pattern | Stock Spark (ms) | Flashpoint Rewrite (ms) | Speedup | Parity SHA-256 |
|---|---|---:|---:|---:|---|
| ETH Router Skew (1M x 50K, NULLs) | NULL-safe SplitJoin | 2516.3 | 1730.6 | **1.45x** | `acf53b726b2e` |
| Polymarket Trade x Book (150K x 20K) | RangeBucket Equi-Join | 456.1 | 433.3 | **1.05x** | `6c1fc5c552aa` |
| JOB/SO 6-Way Graph (300K x 5 dims) | Yannakakis Semi-Join + Pre-Agg | 615.1 | 583.6 | **1.05x** | `d198df2d2b1c` |

## PVLDB 2026 Analytical Spill-Cliff Scaling (Full Public Scale)

| Dataset (Public Scale) | Skew / Join Hazard | Snowflake Small (16 GB/worker) | Flashpoint 16-vCPU + Rewrite |
|---|---|---|---|
| `BlockDB/ETH` (6.16B rows, 825 GB) | `10,000:1` USDT/Uniswap router skew | Single-worker hash partition >16 GB -> remote disk spill | NULL-safe `SplitJoin` isolates hot routers; light keys stay balanced |
| `SII-WANGZJ/Polymarket` (6.6B rows, 279 GB) | Interval range join (`ts BETWEEN start AND end`) | Nested-loop / range blow-up | `RangeBucket` discrete bucket equi-join |
| `IMDB/JOB` + `StackOverflow` (25 GB) | 8–17 way skewed graph joins | Cardinality miss -> intermediate blow-up | `Yannakakis` semi-join + pre-aggregation keeps intermediates linear |
