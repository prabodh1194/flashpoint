# Pathological Real-World Torture Suite — Real Hugging Face Parquet (#81)

Source: `hilbium/ethereum-transactions` (`eth_transactions_2018-05-02_00000.parquet`, `111 MB`, `787,722` real mainnet txs, `11,079:1` `to_address` skew). Zero synthetic rows.

| Real Dataset Workload | Engine Mechanism | Stock Spark (ms) | Flashpoint (ms) | Speedup | Parity SHA-256 |
|---|---|---:|---:|---:|---|
| HF ETH Mainnet Skew (787K real txs, 11,079:1) | gateway.ast_rewriter SplitJoin | 2614.7 | 2415.0 | **1.08x** | `e43e25f64b48` |
| HF ETH Block-Window Range (787K x epochs) | Scala RangeBucketOptimizerRule | 6425.8 | 6713.4 | **0.96x** | `5158fb323932` |
