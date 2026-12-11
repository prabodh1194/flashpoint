# Track A x Track B: AST Patch Blueprint, Proof Gate & MinFlow Scorer (#78)

- Synthesized proof trace: `['R14_SPLITJOIN_AGG_ABOVE_UNION']` in **1.95 ms**.
- MinFlow flush ops (`16` partitions): stock `512` (`$0.002560`) -> MinFlow `16` (`$0.000080`, **-96.9%** PUTs).

## 50-Row Adversarial DuckDB Counterexample Fuzzer (`NULL` + Duplicates + Negatives)

| Candidate Rewrite | Gate Verdict | Gate Latency | Orig SHA | Cand SHA | Diagnosis |
|---|---|---:|---|---|---|
| Verified 2-Table SplitJoin (LEFT ANTI + agg above UNION) | **PASS (Promoted)** | 22.25 ms | `6b2178e14ee5` | `6b2178e14ee5` | exact multiset SHA parity on NULL/dup/neg |
| Verified 3-Table SplitJoin (orders x dims x regions) | **PASS (Promoted)** | 11.05 ms | `643b93c16bab` | `643b93c16bab` | exact multiset SHA parity on NULL/dup/neg |
| Verified Real HF ETH 3-Table (787K txs x addrs x windows) | **PASS (Promoted)** | 157.49 ms | `cfaf9449dee1` | `cfaf9449dee1` | exact SHA parity on real HF Parquet |
| Buggy LLM Candidate 1 (NOT IN with NULL hot-key) | **REJECTED (Blocked)** | 3.2 ms | `6b2178e14ee5` | `07c292e1f09f` | COUNTEREXAMPLE: NULL/agg mismatch |
| Buggy LLM Candidate 2 (AVG pushed below UNION) | **REJECTED (Blocked)** | 3.32 ms | `6b2178e14ee5` | `34dfe492601d` | COUNTEREXAMPLE: NULL/agg mismatch |
