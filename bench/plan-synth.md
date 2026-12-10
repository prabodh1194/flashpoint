# Track A x Track B: AST Patch Blueprint, Proof Gate & MinFlow Scorer (#78)

- Synthesized proof trace: `['R14_SPLITJOIN_AGG_ABOVE_UNION']` in **14.99 ms**.
- MinFlow flush ops (`16` partitions): stock `512` (`$0.002560`) -> MinFlow `16` (`$0.000080`, **-96.9%** PUTs).

## 50-Row Adversarial DuckDB Counterexample Fuzzer (`NULL` + Duplicates + Negatives)

| Candidate Rewrite | Gate Verdict | Gate Latency | Orig SHA | Cand SHA | Diagnosis |
|---|---|---:|---|---|---|
| Verified SplitJoin (LEFT ANTI + agg above UNION) | **PASS (Promoted)** | 11.54 ms | `6b2178e14ee5` | `6b2178e14ee5` | exact multiset SHA parity on NULL/dup/negative rows |
| Buggy LLM Candidate 1 (NOT IN with NULL hot-key) | **REJECTED (Blocked)** | 2.53 ms | `6b2178e14ee5` | `07c292e1f09f` | COUNTEREXAMPLE: NULL/agg mismatch |
| Buggy LLM Candidate 2 (AVG pushed below UNION) | **REJECTED (Blocked)** | 3.5 ms | `6b2178e14ee5` | `34dfe492601d` | COUNTEREXAMPLE: NULL/agg mismatch |
