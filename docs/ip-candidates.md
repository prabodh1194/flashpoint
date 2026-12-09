# IP: two engine bets

Status: problem statement + prior-art screen (first pass, 2026-09-30). Not legal advice.
No code changes. Everything cited here was fetched today unless marked otherwise.

The wrapper is not the IP. Flashpoint's gateway, worksheet and profiles are a product, but
they are reproducible by anyone with the same docs. The two bets below are mechanisms that
compound with use and are hard to copy: an engine that rewrites its own query planner, and a
storage layer that fuses a fast file tier with object storage under Spark's semantics.

---

## Track A — a query planner that evolves itself

### Problem statement

Every shipping optimizer is a fixed program with tunable knobs. Spark enumerates plans from a
static rule set, estimates costs from statistics, and picks a winner. The research line that
"learns" optimization (Bao, Lero, LEON, AutoSteer, learned cardinality estimators) still
steers a fixed candidate set: it chooses among hints, ranks existing plans, or improves cost
estimates. None of them *authors new plan transformations* from the workload in front of them.

We want the planner to be a living artifact: it observes every query a tenant runs, proposes
new rewrite rules and physical operators, proves each candidate safe, measures it in shadow,
and promotes winners into that tenant's planner. Performance then compounds with usage, and
the accepted-rule library becomes a per-tenant asset that no competitor can copy from source.

### What exists (prior art, live-checked)

Learned/steering optimizers:

- Bao — Making Learned Query Optimization Practical (SIGMOD 2021, 224 cites)
- Lero — A Learning-to-Rank Query Optimizer (2023)
- LEON — A New Framework for ML-Aided Query Optimization (2023)
- LOGER — A Learned Optimizer Towards Generating Efficient and Robust Query Execution Plans (2023)
- AutoSteer — Learned Query Optimization for Any SQL Database (2023)
- Steering Query Optimizers: A Practical Take on Big Data Workloads (Microsoft, 2021)
- Learned cardinality estimation line (2021-2022), incl. drift adaptation (Warper, 2022)
- Reinforcement-learning join ordering (2018-2023) and self-driving DBMS work
  (Query-based Workload Forecasting, 2018; Self-Driving DBMS, 2017; MB2, 2021)

LLM-adjacent work:

- DB-GPT: Large Language Model Meets Database (2024)
- GPTuner: LLM-Based Database Tuning (2024/2025); DB-BERT: database tuning that reads manuals (2022)
- Generative Query Optimization in Data Warehousing (2023, 2025) — foundation-model SQL
  generation plus execution optimization; thin traction so far

Patents (Google Patents, fetched today):

- Microsoft, "Dynamic query planning and execution" — US20250258823A1 (2025-08-14), WO2025075779A1
  (2025-04-10). Claims: prompt an LLM to translate query terms into executable functions and
  generate a plan that rewrites the query, then execute it. LLM-as-rewriter.
- Microsoft, "Learning resource consumption models for optimizing big data queries" (2024).
- IBM, "Estimating cardinality selectivity utilizing artificial neural networks" (2021).
- Stardog Union, "System and method for reducing resource usage in a data retrieval process" (2023).
- Carrera Group, "Systems and methods for artificial intelligence-based data system optimization" (2025).

### The unclaimed wedge

Every published system and the Microsoft patent keep the transformation set bounded: hints,
existing plans, or a single LLM rewrite pass. None closes this loop:

1. **Synthesize** candidate rules/operators from execution traces (LLM/agent plus search).
2. **Verify** each candidate: typed plan algebra, differential execution against the original
   semantics on sampled data, property tests, cost bounds.
3. **Shadow-evaluate** accepted candidates on real queries in a cloned session.
4. **Promote** winners into the tenant's planner, versioned and rollbackable.
5. **Transfer** rule artifacts across tenants under isolation, so the engine gets smarter for
   everyone without exposing anyone's data.

Draft claim directions (to be refined by counsel):

- A verification-gated self-extension loop for a query optimizer, where untrusted generated
  transformations are only admitted after differential-semantics checks and cost-envelope checks.
- A tenant-scoped rule artifact store: promote/rollback per tenant, with shadow scoring and
  provenance (which trace, which candidate, which verification evidence).
- Cross-tenant transfer of verified rule artifacts with data isolation and per-tenant opt-in.
- Workload-embedding-guided synthesis scheduling: spend candidate generation where predicted
  gain per dollar is highest.

The moat is three-layered: the mechanism (patentable), the per-tenant learned artifacts
(compounds, not copyable), and the verification harness (engineering depth that generic LLMs
don't provide).

### What must be true for this to be real

- Correctness is non-negotiable: a wrong answer for one extra query shape kills the product.
  The verification harness must be able to reject candidates automatically, not by review.
- The win must be measurable: same SQL, lower p95 elapsed and lower compute-seconds against a
  frozen baseline, per query class.
- Candidate generation must be cheap relative to the gains, or the loop never pays for itself.
- Spark internals coupling: we need plan interception hooks (AQE, rule injection) that survive
  Spark upgrades; otherwise the engine is brittle.

### First MVP on Flashpoint

1. Trace collector: every executed query writes plan text, metrics, tenant id, cost, latency.
2. Candidate lane: an offline agent proposes rewrite candidates for the top query shapes
   (predicate pushdown orders, join strategies, repartition hints, UDF-to-native rewrites).
3. Verifier: differential execution on sampled data plus a cost envelope per candidate.
4. A/B harness: run the same query with and without the rule in a cloned session; record deltas.
5. Artifact store: accepted rules keyed by query fingerprint + tenant, with rollback.
6. Report: p95 latency and compute-seconds per query class, before and after.

Success bar for the first milestone: on the e2e demo workload plus one real tenant workload,
at least 3 accepted rules that beat baseline p95 by 10% without a correctness failure.

---

## Track A — freedom-to-operate & recurring-telemetry architecture (2026-11-29)

Method: live web search across papers, engineering blogs, and patent summaries (not a clearance
opinion and not legal advice; no paid patent database / full CPC `G06F16/2453` claim-chart sweep
completed yet).

### Prior-art screen update (industry + academic + patents)

Industry agentic & telemetry systems:

- **Expedia Group (Spark MCP + LLM tuning)**: connects an LLM to Spark physical plans and stage
  metrics via an open-source Spark History Server MCP server to flag missed broadcasts, skew,
  spills, and join explosions and suggest fixes. Advisory/human-in-loop; does not auto-verify or
  pin/rollback plans.
- **Netflix (agentic parallel Spark tuning)**: uses AI agents to spin up parallel job-config
  variants, aggregate spill/OOM/retry metrics, and codify symptom-to-knob pattern catalogs.
  Tunes configs/knobs in isolated branches rather than synthesizing verified SQL/plan rewrites.
- **Onehouse (Quanton + Spark AI)**: vectorized native execution engine with an embedded AI
  assistant/MCP in the Spark UI for bottleneck diagnosis and tuning recommendations.
- **DataFlint (`spark.plugins` + `@dataflint/mcp-server`)**: low-overhead SparkListener plugin
  and MCP server that compresses Spark event logs, DAGs, and spills into AI-ready context for
  Copilot/Review agents. Telemetry + diagnosis only; no autonomous plan compiler or rollback loop.

Academic & learned/LLM optimizer systems:

- **Microsoft SCOPE / RoPE (Re-Optimizer for Parallel Execution)**: piggybacks runtime cardinality
  and operator-cost telemetry on recurring jobs (~40% of big-data workloads) and feeds those
  statistics back into future compilations. Feeds *stats* to a fixed optimizer; does not
  synthesize new structural rewrites or verify LLM candidates.
- **Microsoft MARQ (NeurIPS / OpenReview)**: meta-prompting framework that iteratively refines
  LLM prompts to rewrite SQL while enforcing query-equivalence checks before accepting a rewrite.
  No multi-day stage/spill telemetry loop or runtime drift auto-rollback.
- **LQRS (IEEE TKDE 2026)**: reinforcement-learning runtime-aware optimizer plugged into Spark
  AQE to adapt join ordering mid-flight. Learned steering/reordering, not offline structural
  synthesis.
- **LEAP (VLDB 2025 / PVLDB 18)**: estimation-free pairwise comparison optimizer for Spark SQL
  join planning. Ranks existing join plans rather than authoring skewed-join rewrites.
- **LITHE (EDBT 2026)**: LLM-based SQL query rewrite advisor.
- **OBELISK (VLDB 2026 / PVLDB 19)**: training-free offline planner combining timeout-constrained
  Bayesian Optimization with a self-evolving LLM reasoner to tune SPM cost-scaling knobs.

Patent & commercial SPM landscape:

- **Microsoft `US20250258823A1` / `WO2025075779A1`** (*Dynamic query planning and execution*):
  prompts an LLM to translate user query terms into functions/modified plan structures and
  executes the rewritten plan. Reads directly on single-pass "LLM rewrites query -> execute".
- **Oracle SQL Plan Management (SPM)** & **Microsoft SQL Server Query Store (`FORCE_LAST_GOOD_PLAN`)**:
  persist historical execution plans, detect regressions, and force/roll back to a previously
  accepted static optimizer baseline. Both govern *optimizer-chosen physical plans*, not
  telemetry-synthesized structural SQL/operator rewrites with injected runtime invariants.
- **Microsoft SCOPE / Peregrine recurring-template patents**: cluster recurring query templates
  and feed historical resource/cardinality telemetry back into allocation and cost models.

### Track A FTO verdict by element

| # | Element | Risk | Why |
|---|---|---|---|
| A1 | Recurring telemetry feedback (10-day history) | **Red** | Covered by Microsoft SCOPE/RoPE, Peregrine, DataFlint, and Databricks `system.query.history`. Commodity telemetry input, not standalone IP. |
| A2 | LLM-based SQL rewrite / hint generation | **Red** | Covered by Microsoft `US20250258823A1`, MARQ, LITHE, and Expedia Spark MCP. Do not claim generic LLM SQL rewriting. |
| A3 | Regression rollback to prior optimizer plan | **Amber** | Oracle SPM and SQL Server Query Store cover rolling back to a *prior optimizer-generated plan*. Our target is rolling back a *synthesized structural rewrite* upon data/skew drift. |
| A4 | Verification-gated synthesis + invariant assertions + drift rollback loop | **Green / Amber** | Combining (i) multi-day Spark stage/skew/spill telemetry -> (ii) structural rewrite synthesis (e.g. skew-salted / sentinel-split join) -> (iii) differential semantic equivalence + cost-envelope gate -> (iv) injected runtime invariant assertions + AQE safety net -> (v) live P95/spill drift auto-rollback to baseline SQL. Narrowest defensible mechanism. |

### 10-day telemetry -> 30-day pinned plan architecture (Flashpoint wedge)

```
Days 1-10: Production Runs (Baseline Catalyst + AQE)
   │  gateway/infrastructure/dag_client.py + SparkListener / EventLog
   │  Captures per-stage: duration (P50/P95/P99), disk/mem spill, shuffle bytes,
   │  actual vs estimated rows, top skewed/NULL/sentinel join keys
   ▼
Offline Plan Compiler (Async, between Day 10 & Day 11)
   │  1. Synthesize candidate structural rewrite (e.g. isolated hot/NULL key split +
   │     dynamic salt N for Zipfian keys, broadcast/repartition hint)
   │  2. Differential Semantic Verifier: run candidate vs baseline on sampled partitions,
   │     assert identical schema, row count, NULL/sentinel handling, and multiset hash
   │  3. Cost-Envelope Check: require >= X% wall-time / spill reduction without OOM
   ▼
Days 11-30: Canary-Pinned Execution (DynamoDB rule artifact + versioned rollback)
   │  • Runtime Invariant Assertions: lightweight pre-check / telemetry counters verifying
   │    the data assumptions baked into the rewrite still hold (hot-key set, volume bound)
   │  • AQE Safety Net: spark.sql.adaptive.enabled stays true for mid-flight coalescing/skew
   │  • Drift Detector & Auto-Rollback (Day 20+): if P95 stage duration, P99/P50 task skew
   │    ratio, spill bytes, or invariant counters breach threshold -> instant rollback to
   │    baseline SQL, mark artifact STALE, and trigger fresh re-synthesis
```

### Open FTO items before Track A filing or public disclosure

1. Claim-chart Microsoft `US20250258823A1` / `WO2025075779A1` independent claims against A4 to
   ensure differential semantic verification + runtime invariant guards + drift rollback clear
   all claim limitations.
2. Run a paid CPC `G06F16/2453` (query optimization) + `G06F11/34` (performance monitoring /
   rollback) sweep for Oracle SPM, SQL Server Query Store, and Databricks Predictive Optimization.
3. Keep `scripts/track_a/` and Track A mechanism details strictly local/uncommitted until
   the issue #45 filing decision gate is cleared.

### Track A empirical prototype results (2026-11-29, real Hugging Face NYC Taxi data)

Executed locally via `scripts/track_a/runner.py` over Spark Connect (`Spark 4.0.2`, `local[4]`,
`:15002`) with ground-truth stage/task metrics captured from Spark UI (`:4040/api/v1`) and
`~/bin/code-guard` at `0 warning(s) across 0/67 file(s)`.

#### Real Hugging Face Parquet corpus (`DinoPonjevic/NYC_TaxiData_RAW`)

- `fhvhv_tripdata_2020-03.parquet`: **13,392,928** real FHVHV trips across March 1–31, 2020
  (`pre_avg_daily_trips = 731,489.3`, `post_avg_daily_trips = 173,137.5`; `originating_base_num`
  NULL rate = `27.13%`).
- `yellow_tripdata_2020-02.parquet`: **6,299,367** real Yellow trips -> aggregated to `feb_ref`
  (**680,475** unique `(pu, do_loc, hr, min10)` corridors, > 2 MB `autoBroadcastJoinThreshold`).
- `yellow_tripdata_2020-03.parquet`: **3,007,687** real Yellow trips (`RatecodeID` NULL rate jumped
  `3.47x` from `0.93%` pre-lockdown to `3.23%` post-lockdown).
- Pre-lockdown top-10 `PULocationID` (`Mar 1–10`): `[79, 138, 61, 132, 234, 231, 161, 37, 230, 148]`.
- Post-lockdown top-10 `PULocationID` (`Mar 18–31`): `[61, 76, 42, 39, 35, 244, 37, 89, 74, 225]`
  (airports `132` JFK / `138` LGA and Midtown dropped out).

#### Synthesis & verification gate (`Days 5–10` training -> `PINNED`)

- `Days 5–10` baseline Catalyst+AQE (`SortMergeJoin`) mean wall time: **2,718.4 ms** (range
  `1,795.7–5,542.1 ms`, `73.3–79.7 MB` shuffle read/write per run).
- Unsafe LLM-style rewrite (`faulty_llm_sql` using `INNER JOIN` instead of `LEFT JOIN`): **REJECTED**
  by differential verifier (`unsafe_rejected = True`).
- Pruned-projection `BroadcastHashJoin` rewrite (`bespoke_sql`): **PROMOTED (`PINNED`)** with exact
  SHA-256 multiset digest match on sample days `[5, 8, 10]` (`927233be7aa8...`,
  `5ee09a0d47a8...`, `fd65356f6504...`).

#### Days 11–14 pre-lockdown benchmark (Baseline Catalyst+AQE vs Bespoke)

| Day | Baseline ms | Bespoke ms | Speedup | Base P50 / P99 ms | Besp P50 / P99 ms | Base Shuffle (B) | Besp Shuffle (B) | Base Disk Spill (B) | Besp Spill (B) | SHA-256 Prefix (Match) |
|---|---|---|---|---|---|---|---|---|---|---|
| Mar 11 | 1,782.92 | 1,312.70 | 1.36x | 701.0 / 1,114.0 | 287.0 / 405.0 | 72,147,756 | 49,278 | 7,780,829 | 0 | `239c7433d215` (True) |
| Mar 12 | 2,001.49 | 1,156.53 | 1.73x | 1,143.0 / 1,267.0 | 231.0 / 290.0 | 68,033,179 | 49,125 | 19,350,726 | 0 | `88e227780220` (True) |
| Mar 13 | 1,570.47 | 1,395.20 | 1.13x | 625.0 / 858.0 | 490.0 / 517.0 | 66,822,771 | 49,188 | 0 | 0 | `25b39d93e5c3` (True) |
| Mar 14 | 1,514.63 | 926.30 | 1.64x | 599.0 / 731.0 | 232.0 / 250.0 | 65,832,771 | 49,318 | 0 | 0 | `69ced62da78d` (True) |

#### March 15–30 COVID-19 lockdown drift & auto-rollback

| Day | Daily Trips | Volume Ratio | Zone Jaccard | Invariant Passed | Rolled Back | Fallback Baseline ms | Fallback Shuffle (B) | Fallback Spill (B) |
|---|---|---|---|---|---|---|---|---|
| Mar 15 | 448,125 | 0.613 | 0.333 | False | **True** | 1,496.91 | 62,820,217 | 15,573,428 |
| Mar 20 | 261,900 | 0.358 | 0.111 | False | **True** | 966.01 | 37,934,627 | 0 |
| Mar 25 | 141,089 | 0.193 | 0.111 | False | **True** | 727.86 | 26,630,579 | 0 |
| Mar 30 | 132,593 | 0.181 | 0.053 | False | **True** | 669.98 | 24,342,653 | 0 |

Registry state transitioned to `ROLLED_BACK` on Mar 15 (`inv=False,invariant_failed`, persisted to
`/tmp/flashpoint-track-a/plan_registry.json`), proving safe fallback on real-world regime drift.

---

## Track B — S3 + EFS fusion (fast disk ops, S3 durability)

### Problem statement

Spark's intermediate data (shuffle, spill, checkpoints) wants POSIX-like latency and random
access. Object storage gives durability and cost but not that. Today the answer is either
local ephemeral disk with recompute-on-loss, or a remote shuffle service, or paying for a
managed NFS tier. We want one storage layer where hot data lives on a fast file tier (EFS
and/or instance NVMe) and durability lives in S3, with Spark-aware semantics: a task writes
locally, the layer flushes to S3 asynchronously, and an executor loss resumes from S3 rather
than recomputing. Cost-aware placement decides what stays hot.

### What exists (prior art, live-checked)

- Alluxio (virtual distributed file system, tiered memory/SSD over object stores; thesis 2018)
- SP-Cache (load-balanced cluster caching, 2018); burst-buffer work over Lustre (Boldio, 2016)
- AWS S3 Files / Mountpoint for S3 / Storage Gateway family, and JuiceFS
  (named from prior knowledge; the AWS product pages were not fetched today)
- AWS patents (fetched today): Storage Gateway cache population optimization (2017), intelligent
  cache eviction (2016), independent evictions from datastore accelerator fleets (2019),
  changelog-based replication of file system changes (2024), asynchronous metadata movement for
  cached volumes (2017)
- EMC/PernixData/Seagate tiered-cache patents (2015-2019); Commvault object store (2020)
- Remote shuffle services (Celeborn, Magnet, push-based shuffle) — industry systems, not papers

### The honest verdict

Generic "cache in front of object storage" is heavily patented (AWS, EMC, PernixData) and
heavily built (Alluxio, JuiceFS, Mountpoint, S3 Files). A broad claim here is not available.
The defensible wedges are narrow and Spark-specific:

- Shuffle-partition-level write-back with crash-consistent manifests: deterministic recovery
  from the object copy on executor loss, including which partitions are complete and reducible,
  without a recompute of the map side.
- Workload-aware placement and promotion learned from job traces (which partitions are re-read,
  when to demote, what to keep hot), with a cost model tied to S3 request pricing.
- EFS as a write-ahead tier with deterministic replay to S3, so a lost executor resumes at
  partition granularity.
- Zero-copy handoff between the Spark block manager and the object layer (no second serialization).

Any investment here needs a freedom-to-operate search first; the patent thicket around storage
gateways is dense.

### First MVP

1. Shuffle writer to EFS with async S3 flush and a per-partition manifest.
2. Kill an executor mid-shuffle; assert the query completes from S3 without a full recompute,
   and record recovery time vs. recompute time.
3. Measure $/GB and $/query against local-disk-only and against the managed alternatives.

---

## How we protect it

- Mechanism claims for Track A first: the verification-gated self-extension loop is the part
  nobody has published or patented as of this screen. File before publishing anything detailed.
- Track B: do the FTO search before writing code we intend to claim; ship it as a product
  differentiator meanwhile, not as a patent bet.
- Trade secret vs patent: rule-artifact stores and cross-tenant transfer policies may be better
  kept as trade secrets; the loop mechanism is worth a filing.
- The real moat is operational: a verification harness that makes generated transformations safe
  is hard to copy, and the per-tenant artifact library only exists after months of usage.

## Open questions

1. Which track gets the first patent filing budget — the planner loop, or the shuffle recovery
   mechanism? (Planner looks more novel; storage looks more immediately useful.)
2. Do we want an IP counsel review of the Microsoft US20250258823A1 claims before we publish
   the planner approach anywhere?
3. Track B economics: is EFS priced low enough to beat a remote shuffle service plus S3, or is
   instance NVMe plus S3 the better fusion?
4. Do we need a third track — a learned cost model that works across Fargate task sizes — to
   make Track A's shadow evaluation cheap?

---

## Track B — freedom-to-operate, first pass (2026-11-11)

Method: public full-text search (Google Patents, queried through a reader proxy after the direct
endpoint rate-limited this IP), targeted vocabulary around shuffle offload, write-back caching in
front of object storage, and partition-level recovery. Not a clearance opinion and not legal
advice. No paid database (Derwent, Patsnap, Lens) was run, and no CPC-class sweep completed —
both are listed as open items below. Everything here is a risk read, not a conclusion.

### The five elements we would actually claim

| # | Element | What it covers |
|---|---|---|
| E1 | Write-back fusion | Executor writes a shuffle partition to a fast tier (EFS / instance NVMe); the layer flushes to S3 asynchronously. |
| E2 | Partition manifest | Per-partition durability state: written, flushed, durable, consumable — the map of what survives. |
| E3 | Deterministic resume | Executor loss resumes the reduce side at partition granularity from S3, with no map-side recompute. |
| E4 | Trace-learned placement | Which partitions stay hot, when to demote, tie the policy to S3 request pricing. |
| E5 | Zero-copy handoff | No second serialization between the Spark block manager and the object layer. |

### What the search turned up

**Closest art found, and it is close.** Tencent `CN115793958A` (published 2023-03-14, family
includes `HK40083101A`) claims, in substance: store shuffle data on an external device so that a
failure during the shuffle does not lose already-stored shuffle data and does not force
regeneration, lifting the executor-local storage limit. That reads directly onto **E1 + E3** — the
stated benefit is exactly our stated benefit. A related Tencent grant, `CN115686346B`
(published 2025-08-26), sits in the same neighbourhood. Confirming whether a US or EP counterpart
exists is the single most important open item in this memo: a CN-only family does not block US
operation, a US grant would.

**The caching thicket is as advertised.** From the September screen, unchanged by today's pass:
AWS Storage Gateway cached-volume patents (cache population, intelligent eviction, fleet
evictions, changelog replication, async metadata movement), plus EMC / PernixData / Seagate
tiered-cache filings from 2015-2019. These cover write-back cache in front of an object store with
cost- or heat-driven eviction — **E1 and E4**.

**Practice, not claims.** Alluxio, JuiceFS, Mountpoint for S3, S3 Files, and the remote shuffle
services (Celeborn, Magnet, push-based shuffle) are prior *practice*. They are not blockers on
their own, but they are obviousness art against any broad claim we might draft, and they make a
"we invented remote shuffle" story unsellable.

**False positives worth recording** so nobody re-runs them: `US10713589B1` (Amazon, "consistent
sort-based record-level shuffling") is ML dataset shuffling, not Spark shuffle — different
meaning of the word, no risk.

### Verdict by element

| Element | Risk | Why |
|---|---|---|
| E1 write-back fusion | **Red** | AWS + EMC/PernixData + Tencent all read on it. Do not file. |
| E4 learned placement | **Red** | AWS eviction/population family covers heat- and cost-driven placement. Do not file. |
| E2 manifest | **Amber** | No direct hit this pass. Durability-state manifests for shuffle partitions look like the narrowest genuinely open space. |
| E3 deterministic resume | **Amber** | Tencent targets the same outcome via external storage; our claim would have to be the *protocol* (state machine + idempotent replay), not the outcome. |
| E5 zero-copy handoff | **Green, but weak** | Probably unclaimed, and probably unprovable as a claim. Engineering value, not IP value. |

### Recommendation

Ship E1, E4 and E5 as product differentiators and keep them out of any filing. If we spend filing
budget on Track B at all, the only defensible target is **E2+E3 as one protocol**: partition-level
durability states, a manifest that is authoritative across executor loss, and an idempotent replay
path on the reduce side. That is narrow, it is where the engineering depth is, and it is the part
no one appears to have claimed. File before publishing the manifest format anywhere.

Track B is therefore **not blocked for building** — it is blocked for *claiming broadly*. The
recovery prototype (issue #46 step 2) can proceed on EFS or NVMe; what must not happen is a public
write-up of the manifest/replay design before a filing decision.

### Open items before any filing decision

1. Confirm US/EP family for `CN115793958A` / `CN115686346B` (Tencent). This decides everything.
2. Claim-chart the AWS Storage Gateway patents against E1 and E4 — by number, not by memory.
3. CPC sweep on a paid database: `G06F16/27` (distributed databases), `G06F12/0866` (cache for
   storage), `G06F11/14` (error recovery and restart), `G06F9/50` (resource allocation).
4. Counsel review of E2/E3 as a single independent claim, with the manifest state machine as the
   point of novelty.
