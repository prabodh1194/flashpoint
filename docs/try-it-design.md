# Flashpoint: Try-It Experience Design

Status: design. No code is changed by this document.
Ceiling: **$20/month total AWS spend**, owner pays personally, no purchases, no commitments.
Scale target: ~50 waitlisted users.
Region and prices: `us-east-1`, verified live.

Verified prices come from the AWS Price List API (`aws pricing get-products`, account
`854955106828`, region `us-east-1`) on 2026-09-30. Fargate Spot is not in the Price List
API (dynamic market price) and is flagged as an assumption, never as a ceiling.

---

## 0. Verdict up front

The always-on gateway dominates the bill: **~$16.5/mo of the $20 is idle infrastructure**
before a single Spark task runs. That leaves ~$3.0/mo for all Spark compute across 50
users, enough for **about one short session per user per month**, not 50 users running
freely.

The design therefore ships a **capped, invite-only pilot**: one XS warehouse, one session
at a time, a hard 10-minute session, a global monthly Spark ceiling of **$3.00**, and a
per-user allowance of **one session per month (~$0.06)**. Bigger allowances require
cutting the idle floor (driver on Spot, smaller gateway, or a serverless control plane);
the levers are listed in §2.7.

Per-user caps are **not real today**: the gateway has no auth, no user identity, and no
owner on records. Until Forge ships, every cap is global and advisory (enforced against
invite codes, not authenticated users). See §3.4.

---

## 1. User experience

### Getting in (waitlist → invite → magic link)

1. Landing page has one action: enter an email. That is a waitlist signup, stored as
   `tryit:{email}` with a join timestamp. No account, no password.
2. The owner promotes emails from the waitlist in batches (there is no self-serve
   promotion). Promotion issues a single-use, time-boxed launch token (e.g. 15 minutes to
   redeem) mailed via SES.
3. The magic link lands on the try-it page with the token in the URL. The gateway mints a
   short-lived server-side session (cookie), marks the token used, and binds this browser
   to one "guest" identity for the duration.

This is identity-lite, not auth. It is the smallest thing that gives the pilot a
per-experiment identity to rate-limit and attribute, and it is throwable the day Forge
ships real accounts.

### The session

- The page has one button: **Launch warehouse**. It creates a fixed `XS` warehouse
  (1 executor); size and resize are disabled in try-it mode.
- Cold start is ~30–60s (driver + one executor). The page shows provisioning state.
- The worksheet is the normal Beacon worksheet: type SQL, get columns/rows. The query
  profile (DAG) is fetched from the driver UI exactly as the product does today
  (`dag.py`).
- A visible timer counts down from **10 minutes** (session deadline) and a small line
  shows the monthly try-it budget remaining.
- One session at a time **globally** (`MAX_WAREHOUSES = 1`). A second user sees "try-it
  is busy, you are next in line" and can retry.

### When the budget runs out

- **Per user**, at one session: the launch button disables with "your monthly try-it
  session is used." Results from the session stay readable (S3, 7-day expiry).
- **Globally**, when month-to-date Spark spend hits the $3.00 envelope: the gateway stops
  all running warehouses, rejects new launches with `429` and "try-it is at capacity for
  this month", and the page offers the waitlist for next month.
- **Session deadline**: at 10 minutes the reaper suspends the warehouse and the page shows
  a final summary plus a link to the profile of the last query.

### What ends it

A session ends three ways, whichever comes first: the 10-minute deadline, the user hitting
**End session**, or a global budget trip. In all three the warehouse is suspended, metering
is finalized, and results/profiles remain readable for 7 days.

---

## 2. Budget math

### 2.1 Verified unit prices (us-east-1, Price List API, 2026-09-30)

| Item | Price | Unit |
|---|---|---|
| EC2 `t4g.small` (Linux, on-demand) | 0.0168 | /h |
| EC2 `t4g.micro` (Linux, on-demand) | 0.0084 | /h |
| EC2 `t4g.nano` (Linux, on-demand) | 0.0042 | /h |
| Public IPv4 (in-use **and** idle) | 0.005 | /h |
| EBS gp3 | 0.08 | /GB-month |
| Fargate ARM vCPU | 0.03238 | /vCPU-h |
| Fargate ARM memory | 0.00356 | /GB-h |
| Fargate x86 vCPU | 0.04048 | /vCPU-h |
| Fargate x86 memory | 0.004445 | /GB-h |
| Fargate ephemeral storage (>20 GB free) | 0.000111 | /GB-h |
| CloudWatch Logs ingest (Standard) | 0.50 | /GB |
| CloudWatch Logs storage | 0.03 | /GB-month |
| ECR storage | 0.10 | /GB-month |
| AWS Budgets, non-action | 0.00 | /budget-day |
| AWS Budgets, **action-enabled** | 0.10 | /budget-day |

Derived from the task definitions (`infra/ecs.tf`), on-demand ARM:

| Task | vCPU / GB | On-demand cost |
|---|---|---|
| driver (`4096` / `16384`) | 4 / 16 | **$0.18648/h** |
| executor (`2048` / `8192`) | 2 / 8 | **$0.09324/h** |

Fargate Spot is a dynamic market price and is not in the Price List API. Planning
assumption: **~70% off on-demand** (executor ≈ $0.028/h). Never rely on Spot for the
ceiling; the ceiling math in §2.6 uses the worst case.

### 2.2 Fixed idle cost (the always-on floor)

`t4g.small` for 730 h, one AL2023 **minimal** root volume (the Terraform `most_recent`
filter currently selects the minimal AMI, verified 2 GiB gp3), one public IPv4:

| Line | Compute | $/month |
|---|---|---|
| Gateway EC2 `t4g.small` | 0.0168 × 730 | 12.26 |
| Gateway public IPv4 | 0.005 × 730 | 3.65 |
| Root EBS gp3 2 GiB | 2 × 0.08 | 0.16 |
| ECR image storage (~3 GiB) | 3 × 0.10 | 0.30 |
| DynamoDB + S3 + CloudWatch + misc |, | 0.10 |
| AWS Budgets (alert-only) |, | 0.00 |
| **Fixed idle total** | | **≈ 16.47** |

Notes that matter:

- The public IPv4 is billed **whether the instance is running or stopped** (idle rate is
  the same $0.005/h), so it is truly fixed as long as a stable address is required.
- `enable_vpc_endpoints = false` keeps NAT/interface endpoints at $0; this holds for the
  try-it deployment (interface endpoints alone are ~$22/mo).
- A leftover log group `/aws/ecs/containerinsights/flashpoint-dev-cluster/performance`
  exists in the account; Container Insights ingests to CloudWatch Logs while the cluster
  runs. Budget a small line for it and trim if it grows (see §6).
- If the root volume is enlarged to a realistic size for the repo + `uv` venv (say 10 GiB),
  EBS becomes $0.80/mo and fixed idle becomes ~$17.11.

**Spark envelope:** $20.00 − $16.47 fixed − $0.50 safety margin = **$3.03/mo**.

### 2.3 Per-session cost (XS = 1 executor)

Billed from name-claim (`session_started_at`) through suspend, so the ~1-minute cold start
is billed. Assume ~15 MB of driver/executor log ingestion per 10 minutes.

| Component | 10-min session (0.1833 h) | 15-min session (0.2667 h) |
|---|---|---|
| Driver (on-demand ARM) | 0.0342 | 0.0497 |
| Executor (Spot ≈ 70% off) | 0.0051 | 0.0075 |
| Public IPv4 × 2 tasks | 0.0018 | 0.0027 |
| CloudWatch Logs ingest | 0.0075 | 0.0125 |
| **Typical total** | **≈ 0.049** | **≈ 0.072** |
| **Worst case (executor on-demand)** | ≈ 0.061 | **≈ 0.090** |

### 2.4 How many sessions the envelope buys

At the $3.03 Spark envelope:

| Session model | Cost each | Sessions/month | Per user (50) |
|---|---|---|---|
| 10-min typical | 0.049 | 61 | 1.2 |
| 15-min typical | 0.072 | 42 | 0.8 |
| 15-min worst case | 0.090 | 34 | 0.7 |

### 2.5 Per-user cap, all-max vs realistic

**All-max** (every waitlisted user redeems exactly one session):

- 50 × 10-min typical = **$2.45** → fits under $3.03. ✔
- 50 × 15-min typical = **$3.60** → exceeds the envelope. ✘

**Realistic utilisation** (Snowflake-style demos: ~25% of a waitlist actually runs
something, ~30 sessions/month): 30 × $0.05 = **$1.50**, leaving ~$1.5 of headroom. ✔

The binding constraint is the all-max case, so the cap is sized for it.

### 2.6 The smallest safe cap

Sized so that **50 users × one maximally-expensive allowed session** stays under the
Spark envelope:

| Knob | Value | Why |
|---|---|---|
| Warehouse size | `XS` only | halves executor spend, bounds per-session cost |
| Session length | **10 minutes** hard | 50 × $0.049 = $2.45 < $3.03 |
| Per-user allowance | **1 session/month** (≈ $0.06) | $3.03 ÷ 50 |
| Global Spark ceiling | **$3.00/month** | envelope minus margin |
| Global sessions/month | **60** | 60 × $0.049 = $2.94 |
| Global concurrency | **1 warehouse** | bounds simultaneous burn and driver count |
| Global sessions/day | **3** | bounds a single day's burn to ~$0.15 |

Smallest safe per-user cap: **one 10-minute XS session per month, ≈ $0.06.**

### 2.7 Config rate is wrong, the meter undercounts

`gateway/config.py` sets `HOURLY_RATE['XS'] = 0.08` (and every size is `0.08 ×
executor_count`). Verified reality: the on-demand driver alone is **$0.186/h**, so a running
XS warehouse costs ≈ **$0.21/h** (driver + one Spot executor). The meter undercounts by
~2.7×, and it ignores the driver at every size. A global guard that trusts `cost_usd` from
`meters.py` will not stop the bill. This must be fixed (or a `REAL_HOURLY_RATE` added and
used by the guard) before the ceiling is enforced on metered data.

### 2.8 Levers to raise the per-user cap (ordered by impact per unit of work)

1. **Launch the driver on Fargate Spot too.** 10-min session drops to ~$0.020; envelope
   supports ~150 sessions (3/user). One-line change, product tradeoff: a Spot reclaim ends
   the session.
2. **Downsize the gateway to `t4g.micro`.** Frees ~$6.13/mo; envelope ~$9.16 (~180
   sessions). Must first confirm the gateway (FastAPI + `pyspark` client import, no local
   JVM) fits in 1 GiB.
3. **Trim logging** (disable Container Insights performance stream, drop driver logs to
   WARN). Cuts the least-certain per-session line.
4. **Move the control plane serverless** (Lambda + API Gateway + DynamoDB). Removes the
   $12.26 + $3.65 floor entirely, but is a rewrite, not this milestone.

---

## 3. Enforcement design

### 3.1 AWS Budgets, verified: it cannot stop ECS tasks

Verified live from the AWS Billing docs (Configuring budget actions): available actions are
**applying an IAM policy or an SCP, and targeting specific Amazon EC2 or Amazon RDS
instances.** ECS tasks are not a supported target. So AWS Budgets is an **alerting + IAM
hardening** layer here, not an ECS kill switch.

- Use an **alert-only** budget at 50 / 80 / 100% of $20 (SNS → email). The Price List API
  lists non-action budget-days at $0.00; action-enabled budget-days at $0.10/day
  (**~$3.00/mo**, 15% of the ceiling). **Do not enable budget actions**, the gateway guard
  is free and knows about ECS.
- Defense in depth (optional, later): budget → SNS → Lambda → `ecs:StopTask` on tasks tagged
  `Project=flashpoint`, plus set the kill-switch flag. This is the only AWS-native path to
  hard-stop ECS, and it is a Lambda, not a budget action.

### 3.2 Gateway-side global spend guard (buildable now)

Money paths have one source of truth already: `gateway/config.py`. The guard reuses
`meters.py` and the existing reaper pattern.

- New `budget.py`: month-to-date spend = Σ `cost_usd` over the current month across all
  meters, computed with **corrected real rates** (§2.7), plus a `can_launch()` predicate.
- `routes_warehouses.create_warehouse` and `resume_warehouse` call `budget.can_launch()`
  before launching; over the cap → `429`.
- A periodic guard (same loop shape as `reap_idle_warehouses`) stops every running
  warehouse when month-to-date spend ≥ `SPARK_BUDGET_USD - margin`, and sets a
  `kill_switch` flag in DynamoDB that `can_launch()` also reads.
- Fixed idle is assumed already spent; the guard enforces the **Spark envelope**
  ($3.00), not the full $20. Cost Explorer actuals (24h lag) are a backstop only.

### 3.3 Per-user quota, blocked on Forge

There is **no auth and no multi-tenancy** today: no user id, no `owner` on warehouse or
query records, no login. A "per-user cap" cannot exist until a request carries an
authenticated user id. Until then:

- Caps are **global** (§3.2), not per-user.
- The per-user allowance is approximated by **single-use invite tokens + a server-side
  cookie**, which is rate-limiting against a browser, not a cap on a person. Anyone with a
  fresh invite and a cleared cookie is a new "user".

When Forge lands, the quota is: `owner` on the warehouse/query records, a per-owner monthly
`cost_usd` counter, and an ownership check on every `/warehouses/{name}/*` route.

### 3.4 Buildable now vs blocked on Forge

| Control | Now | Blocked on Forge |
|---|---|---|
| Global monthly Spark ceiling ($3.00) + kill switch | ✅ | |
| Driver/executor metering at real rates | ✅ | |
| Driver launch on Spot (optional lever) | ✅ | |
| Size forced to XS; resize disabled in try-it mode | ✅ | |
| Session deadline (10 min) via reaper | ✅ | |
| `MAX_WAREHOUSES = 1`, `MAX_SESSIONS_PER_DAY = 3` | ✅ | |
| Invite tokens / magic links (rate-limit, not identity) | ✅ | |
| Alert-only AWS Budget | ✅ | |
| **Per-user monthly dollar quota** | | ⛔ identity + `owner` |
| **Per-user "one session" enforcement** | | ⛔ identity + `owner` |
| **Ownership checks on warehouse routes** | | ⛔ identity + `owner` |

---

## 4. Abuse guardrails

| Guardrail | Value | Enforced by |
|---|---|---|
| One session at a time (global) | `MAX_WAREHOUSES = 1` | existing create/claim path |
| Max session minutes | 10 | `session_deadline` on the record; reaper |
| Max sessions per day (global) | 3 | day counter in `budget.py` |
| Max sessions per month (global) | 60 | month counter in `budget.py` |
| Monthly Spark ceiling | $3.00 | `budget.can_launch()` + kill switch |
| Email gating | waitlist + single-use invite token | landing page + gateway token check |
| Invite token TTL | 15 minutes, single use | token record in DynamoDB |
| Warehouse size | XS only, no resize | request validation in try-it mode |
| Query deadline | 60s (down from 300s) | `QUERY_TIMEOUT_S` |
| Results retention | 7 days | existing S3 lifecycle |
| Rate limit per invite/IP | e.g. 1 launch / 5 min | gateway check |

Explicit non-goals for the pilot: teams, sharing, scheduling, saved worksheets, arbitrary
sizes, and multi-warehouse per user.

---

## 5. Implementation plan

Every task becomes a GitHub Project board issue **before** work starts (repo workflow).
Milestone column is where the work belongs. Sizes are one-line.

### Ember, storage + compute

| # | Task | Notes |
|---|---|---|
| E1 | Add `FLASHPOINT_DRIVER_CAPACITY` and launch the driver via `FARGATE_SPOT` when `spot` | optional lever §2.8; biggest per-session saving |
| E2 | Measure gateway RSS on `t4g.micro` (no local JVM); record fit/no-fit | decides lever §2.8 #2 |
| E3 | Add `session_deadline` to warehouse records at create/resume; reaper stops past it | 10-min cap |

### Kindle, warehouse layer

| # | Task | Notes |
|---|---|---|
| K1 | Add `budget.py`: month-to-date spend, `can_launch()`, kill-switch read/write | guard core |
| K2 | Add `REAL_HOURLY_RATE` table (verified ARM on-demand) and use it in the guard | fixes §2.7 undercount |
| K3 | Gate `create_warehouse` / `resume_warehouse` on `budget.can_launch()` → `429` | launch denial |
| K4 | Guard loop: stop all running warehouses + set kill switch at the ceiling | stop running work |
| K5 | Add global daily/monthly session counters with `MAX_SESSIONS_PER_DAY/MONTH` | abuse caps |
| K6 | Try-it mode: force `XS`, reject `/resize`, lower `QUERY_TIMEOUT_S` | size + query bounds |
| K7 | Config for the try-it deployment: `MAX_WAREHOUSES=1`, `SPARK_BUDGET_USD=3.00` | config only |

### Forge, catalog + multi-tenancy (required for real per-user caps)

| # | Task | Notes |
|---|---|---|
| F1 | Authenticated identity (email magic link or OIDC) on gateway requests | unblocks all per-user caps |
| F2 | Write `owner` on warehouse + query records; add per-owner monthly counter | attribution |
| F3 | Per-user quota enforcement + ownership checks on `/warehouses/{name}/*` | the real cap |

### Beacon, UI

| # | Task | Notes |
|---|---|---|
| B1 | Try-it landing page: email capture + waitlist write | entry |
| B2 | Session page: launch button, provisioning state, 10-min countdown, budget-remaining line | core loop |
| B3 | "Allowance used" and "at capacity this month" states + waitlist CTA | budget-out UX |
| B4 | Confirm the query-profile DAG renders in the try-it worksheet | existing `dag.py` + profile view |

### Infra

| # | Task | Notes |
|---|---|---|
| I1 | Alert-only AWS Budget at 50/80/100% → SNS → email (no actions) | free per §3.1 |
| I2 | SES identity + magic-link sender | invite delivery |
| I3 | Verify Container Insights log volume; disable the performance stream if costly | hidden line §2.2 |
| I4 | (Later) budget → SNS → Lambda → `ecs:StopTask` + kill switch | defense in depth |

**Ordered first slice** (smallest end-to-end pilot): E3, K1, K2, K3, K4, K6, K7, B2, I1.
Everything else follows once the guard holds under load.

---

## 6. Open questions and risks

- **Fargate Spot price** is dynamic and not quotable from the Price List API. The ceiling
  math uses on-demand worst case; Spot is upside, never an assumption.
- **CloudWatch Logs volume** is the least-certain per-session line. Spark drivers are
  chatty; a 15-minute session could emit far more than 15 MB. Measure in the pilot and
  lower log levels / disable Container Insights if the line grows.
- **`t4g.micro` fit** is unverified; the `pyspark` client import is the risk. Do not
  downsize until E2 passes.
- **The pilot is global-serial.** At one warehouse and 60 sessions/month it serves 50 users
  only as a demo, not as a product. Real concurrency needs Forge (identity + per-user caps)
  and a fixed-cost reduction (Spot driver, smaller gateway, or serverless control plane).
- **No auth means no real per-user cap.** State this limitation in the pilot's copy; do not
  present the allowance as a security boundary.
