# Flashpoint: Try-It Experience Design

Status: design. No code is changed by this document.
Ceiling: **$20/month total AWS spend**, owner pays personally, no purchases, no commitments.
Scale target: ~50 waitlisted users.
Region and prices: `us-east-1`, verified live.

Verified prices come from the AWS Price List API (`aws pricing get-products`, account `854955106828`, region `us-east-1`) on 2026-09-30. Fargate Spot is not in the Price List API (dynamic market price) and is flagged as an assumption, never as a ceiling.

## 0. Verdict up front

The always-on gateway dominates the bill: **~$16.5/mo of the $20 goes to idle infrastructure** before a single Spark task runs. That leaves ~$3.0/mo for all Spark compute across 50 users, enough for **about one short session per user per month** instead of 50 users running freely.

We ship a **capped, invite-only pilot**: one XS warehouse, one session at a time, a hard 10-minute session, a global monthly Spark ceiling of **$3.00**, and a per-user allowance of **one session per month (~$0.06)**. Raising that allowance means cutting the idle floor (driver on Spot, smaller gateway, or a serverless control plane), using the levers in §2.8.

Per-user caps are **not real today** because the gateway has no auth, no user identity, and no owner on records. Until Forge ships, every cap is global and advisory, enforced against invite codes instead of authenticated users (see §3.4).

## 1. User experience

### Getting in (waitlist → invite → magic link)

The landing page has one action: enter an email. That writes a waitlist signup as `tryit:{email}` with a join timestamp, with no account and no password. The owner promotes emails from the waitlist in batches since there is no self-serve promotion, and each promotion issues a single-use, time-boxed launch token (e.g. 15 minutes to redeem) mailed via SES. When the magic link lands on the try-it page with the token in the URL, the gateway mints a short-lived server-side session cookie, marks the token used, and binds that browser to one "guest" identity for the duration.

This is lightweight session tracking instead of full auth. It is the smallest piece that gives the pilot a per-experiment identity to rate-limit and attribute, and we can throw it away the day Forge ships real accounts.

### Running a session and hitting the cap

The session page has one button, **Launch warehouse**, which creates a fixed `XS` warehouse with 1 executor (size and resize are disabled in try-it mode). Cold start takes ~30-60s for the driver and one executor while the page shows provisioning state. Inside the session, users get the normal Beacon worksheet: type SQL, get columns and rows, and pull the query profile DAG from the driver UI via `dag.py` just as the product works today. A timer counts down from **10 minutes** (the session deadline) beside a small line showing the remaining monthly try-it budget. Only one session can run at a time **globally** (`MAX_WAREHOUSES = 1`), so a second user sees "try-it is busy, you are next in line" and can retry.

A session ends in one of three ways, whichever comes first: the 10-minute deadline hits (the reaper suspends the warehouse and shows a summary plus a link to the last query's profile), the user clicks **End session**, or month-to-date Spark spend hits the **$3.00** global envelope. When a user finishes their single allowed monthly session, the launch button disables with "your monthly try-it session is used." If the global $3.00 envelope trips, the gateway stops all running warehouses, rejects new launches with `429` and "try-it is at capacity for this month", and the page points visitors to the waitlist for next month. In every ending, metering finalizes and S3 keeps results and profiles readable for 7 days.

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

Fargate Spot is a dynamic market price and does not appear in the Price List API. Our planning assumption is **~70% off on-demand**, or ≈ $0.028/h for the executor, though we never rely on Spot for the ceiling because §2.6 uses the worst case.

### 2.2 Fixed idle cost, the always-on floor

`t4g.small` for 730 h, one AL2023 **minimal** root volume (the Terraform `most_recent` filter currently picks the minimal AMI, verified 2 GiB gp3), one public IPv4:

| Line | Compute | $/month |
|---|---|---|
| Gateway EC2 `t4g.small` | 0.0168 × 730 | 12.26 |
| Gateway public IPv4 | 0.005 × 730 | 3.65 |
| Root EBS gp3 2 GiB | 2 × 0.08 | 0.16 |
| ECR image storage (~3 GiB) | 3 × 0.10 | 0.30 |
| DynamoDB + S3 + CloudWatch + misc |, | 0.10 |
| AWS Budgets (alert-only) |, | 0.00 |
| **Fixed idle total** | | **≈ 16.47** |

Notes that matter for this floor: public IPv4 is billed **whether the instance is running or stopped** at the same $0.005/h idle rate, so it stays fixed as long as we want a stable address. Keeping `enable_vpc_endpoints = false` leaves NAT and interface endpoints at $0, whereas interface endpoints alone would add ~$22/mo. A leftover log group `/aws/ecs/containerinsights/flashpoint-dev-cluster/performance` still exists in the account and ingests Container Insights metrics to CloudWatch Logs while the cluster runs, so budget a small line for it and trim it if it grows, as noted in §6. Enlarging the root volume to a realistic size for the repo and `uv` venv like 10 GiB puts EBS at $0.80/mo and fixed idle at ~$17.11.

That leaves a **Spark envelope** of $20.00 − $16.47 fixed − $0.50 safety margin = **$3.03/mo**.

### 2.3 Per-session cost (XS = 1 executor)

Billing runs from name-claim (`session_started_at`) until suspend, so the ~1-minute cold start counts. Assume ~15 MB of driver and executor log ingestion per 10 minutes.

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

If every waitlisted user redeems one session (**all-max**), 50 × 10-min typical runs **$2.45**, which fits under $3.03 ✔, whereas 50 × 15-min typical hits **$3.60** and exceeds the envelope ✘. In **realistic utilisation** (like Snowflake-style demos where ~25% of a waitlist actually runs something, around ~30 sessions/month), 30 × $0.05 is **$1.50**, which leaves ~$1.5 of headroom ✔. Because the all-max case is the binding constraint, we size the cap for it.

### 2.6 The smallest safe cap

Sized so that **50 users × one maximally-expensive allowed session** stays under the Spark envelope:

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

### 2.7 Config rate is wrong and the meter undercounts

`gateway/config.py` sets `HOURLY_RATE['XS'] = 0.08`, and every size is `0.08 × executor_count`. Verified reality shows the on-demand driver alone costs **$0.186/h**, so a running XS warehouse costs ≈ **$0.21/h** with driver plus one Spot executor. The meter undercounts by ~2.7× and ignores the driver at every size. Any global guard trusting `cost_usd` from `meters.py` will miss the bill, so we have to fix this or add a `REAL_HOURLY_RATE` for the guard before enforcing a ceiling on metered data.

### 2.8 Levers to raise the per-user cap (ordered by impact per unit of work)

1. **Launch the driver on Fargate Spot too.** A 10-min session drops to ~$0.020, so the envelope supports ~150 sessions (3/user). It is a one-line change whose product tradeoff is that a Spot reclaim ends the session.
2. **Downsize the gateway to `t4g.micro`.** That frees ~$6.13/mo and raises the envelope to ~$9.16 (~180 sessions), though we must first confirm FastAPI plus the `pyspark` client import with no local JVM fits in 1 GiB.
3. **Trim logging.** Disabling the Container Insights performance stream and dropping driver logs to WARN cuts the least-certain per-session line.
4. **Move the control plane serverless** on Lambda, API Gateway, and DynamoDB. That removes the $12.26 + $3.65 floor completely, though it is a full rewrite and out of scope for this milestone.

## 3. Enforcement design

### 3.1 AWS Budgets, verified: it cannot stop ECS tasks

Verified live from the AWS Billing docs on configuring budget actions: available actions are **applying an IAM policy or an SCP, and targeting specific Amazon EC2 or Amazon RDS instances.** Because ECS tasks are not a supported target, AWS Budgets works as an **alerting + IAM hardening** layer here instead of an ECS kill switch.

Set up an **alert-only** budget at 50 / 80 / 100% of $20 via SNS → email. The Price List API lists non-action budget-days at $0.00 and action-enabled budget-days at $0.10/day (**~$3.00/mo**, 15% of the ceiling), so **do not enable budget actions** when the gateway guard is free and understands ECS. Later, for defense in depth, you can wire budget → SNS → Lambda → `ecs:StopTask` on tasks tagged `Project=flashpoint` plus flip the kill-switch flag, which is the only AWS-native hard-stop for ECS and requires a Lambda instead of a budget action.

### 3.2 Gateway-side global spend guard, buildable now

Money paths already share one source of truth in `gateway/config.py`, so the guard reuses `meters.py` and the existing reaper pattern. A new `budget.py` computes month-to-date spend as Σ `cost_usd` over the current month for all meters using the **corrected real rates** from §2.7 and exposes a `can_launch()` predicate. Both `routes_warehouses.create_warehouse` and `resume_warehouse` check `budget.can_launch()` before launching and return `429` when over the cap. A periodic guard matching the `reap_idle_warehouses` loop stops every running warehouse once month-to-date spend reaches `SPARK_BUDGET_USD - margin` and sets a `kill_switch` flag in DynamoDB that `can_launch()` also reads. Fixed idle spend is assumed already spent, so the guard enforces the **$3.00 Spark envelope** instead of the full $20, while Cost Explorer actuals with their 24h lag act only as a backstop.

### 3.3 Per-user quota, blocked on Forge

There is **no auth and no multi-tenancy** today: no user id, no `owner` on warehouse or query records, and no login. A real per-user cap cannot exist until requests carry an authenticated user id. Until then, caps stay **global** (§3.2) instead of per-user, and the per-user allowance relies on **single-use invite tokens + a server-side cookie**, which only rate-limits a browser and cannot cap a person because anyone with a fresh invite and cleared cookie looks like a new user.

Once Forge lands, the quota adds `owner` to warehouse and query records, tracks a per-owner monthly `cost_usd` counter, and checks ownership on every `/warehouses/{name}/*` route.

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

Explicit non-goals for the pilot are teams, sharing, scheduling, saved worksheets, arbitrary sizes, and multi-warehouse per user.

## 5. Implementation plan

Every task becomes a GitHub Project board issue **before** work starts per repo workflow, placed under the milestone column it belongs to.

**Ember, storage + compute**

| # | Task | Notes |
|---|---|---|
| E1 | Add `FLASHPOINT_DRIVER_CAPACITY` and launch the driver via `FARGATE_SPOT` when `spot` | optional lever §2.8; biggest per-session saving |
| E2 | Measure gateway RSS on `t4g.micro` (no local JVM); record fit/no-fit | decides lever §2.8 #2 |
| E3 | Add `session_deadline` to warehouse records at create/resume; reaper stops past it | 10-min cap |

**Kindle, warehouse layer**

| # | Task | Notes |
|---|---|---|
| K1 | Add `budget.py`: month-to-date spend, `can_launch()`, kill-switch read/write | guard core |
| K2 | Add `REAL_HOURLY_RATE` table (verified ARM on-demand) and use it in the guard | fixes §2.7 undercount |
| K3 | Gate `create_warehouse` / `resume_warehouse` on `budget.can_launch()` → `429` | launch denial |
| K4 | Guard loop: stop all running warehouses + set kill switch at the ceiling | stop running work |
| K5 | Add global daily/monthly session counters with `MAX_SESSIONS_PER_DAY/MONTH` | abuse caps |
| K6 | Try-it mode: force `XS`, reject `/resize`, lower `QUERY_TIMEOUT_S` | size + query bounds |
| K7 | Config for the try-it deployment: `MAX_WAREHOUSES=1`, `SPARK_BUDGET_USD=3.00` | config only |

**Forge, catalog + multi-tenancy (required for real per-user caps)**

| # | Task | Notes |
|---|---|---|
| F1 | Authenticated identity (email magic link or OIDC) on gateway requests | unblocks all per-user caps |
| F2 | Write `owner` on warehouse + query records; add per-owner monthly counter | attribution |
| F3 | Per-user quota enforcement + ownership checks on `/warehouses/{name}/*` | the real cap |

**Beacon, UI**

| # | Task | Notes |
|---|---|---|
| B1 | Try-it landing page: email capture + waitlist write | entry |
| B2 | Session page: launch button, provisioning state, 10-min countdown, budget-remaining line | core loop |
| B3 | "Allowance used" and "at capacity this month" states + waitlist CTA | budget-out UX |
| B4 | Confirm the query-profile DAG renders in the try-it worksheet | existing `dag.py` + profile view |

**Infra**

| # | Task | Notes |
|---|---|---|
| I1 | Alert-only AWS Budget at 50/80/100% → SNS → email (no actions) | free per §3.1 |
| I2 | SES identity + magic-link sender | invite delivery |
| I3 | Verify Container Insights log volume; disable the performance stream if costly | hidden line §2.2 |
| I4 | (Later) budget → SNS → Lambda → `ecs:StopTask` + kill switch | defense in depth |

Ordered first slice (smallest end-to-end pilot): E3, K1, K2, K3, K4, K6, K7, B2, I1. Everything else follows once the guard holds under load.

## 6. Open questions and risks

Fargate Spot pricing is dynamic and cannot be quoted from the Price List API, so ceiling math uses the on-demand worst case and treats Spot only as upside. CloudWatch Logs volume is the least-certain per-session cost because Spark drivers are chatty and a 15-minute session could emit far more than 15 MB; measure it in the pilot and lower log levels or disable Container Insights if it grows.

Whether `t4g.micro` fits is still unverified because of the `pyspark` client import, so do not downsize until E2 passes. Finally, at one warehouse and 60 sessions/month the pilot is global-serial, acting for 50 users only as a demo and not as a product, and since there is no auth we should state plainly in the pilot copy that the allowance is not a security boundary.
