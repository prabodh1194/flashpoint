# Pathological Real-World Torture Suite — Real Hugging Face Parquet (#81)

Sources (0 synthetic rows, 3-run median in isolated JVMs):
- `hilbium/ethereum-transactions` (`eth_transactions_2018-05-02_00000.parquet`, `111 MB`, `787,722` real mainnet txs, `11,079:1` `to_address` skew)
- `mikex86/stackoverflow-posts` (`stackoverflow-posts-00000-of-00058.parquet`, `390 MB`, `1,000,000` real posts)

| Real Dataset Workload | Engine Mechanism | Verified EXPLAIN Plan Diff | Stock (ms) | Flashpoint (ms) | Speedup | Parity SHA-256 |
|---|---|---|---:|---:|---:|---|
| HF ETH Mainnet ±30m Range (787K real txs) | Scala RangeBucketOptimizerRule | `BroadcastNestedLoopJoin -> RangeBucket(_fp_bkt_l)` | 673.5 | 306.8 | **2.2x** | `531cb641d297` |
| HF ETH Mainnet 11,079:1 Skew (787K real txs) | gateway.planner SplitJoin AST | `SortMergeJoin -> SortMergeJoin` | 483.7 | 1918.0 | **0.25x** | `3431a1d8a9e5` |
| HF StackOverflow 1M Q×A Graph (390 MB Parquet) | Scala AqoraBushyJoinOrderRule | `SortMergeJoin -> ShuffledHashJoin` | 412.0 | 323.2 | **1.27x** | `0a2cf1e54fd8` |

> **Honest note on the `0.25x` ETH SplitJoin row:** On a `51 MB` local table with zero worker disk spill, scanning `eth_tx` 3× (`__fp_hot`, `__fp_heavy`, `__fp_light`) costs 4× more I/O than Spark's single-pass `SortMergeJoin`. This is why `gateway/api/plans.py` only pins rewrites when `opt.duration_ms <= base.duration_ms`; `SplitJoin` belongs strictly on multi-GB spilling joins.
