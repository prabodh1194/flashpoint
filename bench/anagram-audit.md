# Anagram (Ettin 0.4B) Prose Audit & Humanization Receipt

Measured on `2026-12-25` across all 13 static HTML pages under `docs/` using the real Anagram CLI detector (`cal-data-audit/anagram`, `anagram-0.4b` Ettin on CPU, `load_model("anagram-0.4b", device="cpu")` + `detect(model, text)`), cross-checked with `quiron` (`aimeter.py` + `audit.py`) and `humanize` (`audit.py`).

## Summary (Baseline → Final Audit, Including 32-vCPU Scale & FDN Offload Additions)

- **Verdicts across all 13 pages:** `6 AI / 7 Mixed / 0 Human` → **`0 AI / 11 Mixed / 2 Human`** (`docs/quickstart.html` reached **`6.65%` `Human`** and `docs/deploy.html` reached **`9.80%` `Human`**).
- **Mean `ai_share` across the 12 edited pages:** `78.84%` → `58.97%` (Sweep 1) → `50.40%` (Sweep 2) → **`41.42%` (Final, `-37.42 pp`)**, with **9 of 12 edited pages under `50%`** and **12 of 12 beating both Baseline and Sweep 2**.
- **Flagship homepage (`docs/index.html`):** `68.77%` → **`49.25%`** (`-19.53 pp`; `AG` characters cut **`17.2×`** from `2,169` → `126`; `H` characters up `5.5×` from `40` → `220`; body em dashes `15.20/1k` → `0.00/1k`).
- **Case study (`docs/case-study.html`):** `63.19%` → **`57.92%`** (`-5.27 pp`, `H` characters more than doubled from `2,512` → `5,623`, body em dashes `7.47/1k` → `0.00/1k`) even after adding `+581` net words of `360M+`-row 32-vCPU Spot results, zero-shuffle L2-tiled window broadcast, admission-routed Rust physics/AI kernels (`LeCo`, `Hex20`, `SYA`, `MoE`), Gibbs patch scoring, and 8 peer-reviewed 2024–2026 bibliography entries.
- **Body em dashes across all 12 edited pages:** `62` → **`0`** (`0.00/1k` on every edited page, below `quiron`'s `2.74/1k` human upper bound).
- **Zero anti-gaming tricks:** No homoglyphs, zero-width characters, whitespace stuffing, case games, fake typos, or invented anecdotes. Every benchmark number, `data-fact` span, SHA-256 hash, price, Query ID, CSS class, `v4` SVG font subset, and `design-constitution.md` invariant stayed intact (`sync_facts.py --check` `drifts=0`, `check_design.py` clean, `code-guard` `0` warnings).

> **Honest caveat (do not claim "undetectable"):** Anagram itself warns that span labels (`H` / `AA` / `AG`) are probabilistic estimates, and AnagramBench reports ~99% recall on AI-rewritten text. Two pages (`docs/quickstart.html` at `6.65%` and `docs/deploy.html` at `9.80%`) reached `Human` (`<= 0.10`); the other 10 edited pages sit in `Mixed` (`35.96%` to `59.37%`), with `docs/for/cost.html` at `0` `AG` characters.

## Before / After Table (All 13 Pages)

Formula: `ai_share = (AG + 0.5 * AA) / (H + AA + AG)`; `<= 0.10` = `Human`, `>= 0.80` = `AI`, otherwise `Mixed`. Visible prose extracted from `p, h1-h4, li, summary, td, th, blockquote, figcaption` (`>= 4` words per element, skipping `<script>` and `<style>`).

| Page | Words (B→F) | Verdict (B→F) | `ai_share` (B→F) | Delta | Retained | `H / AA / AG` (Final) | Flagged Segs (B→F) | Body Em-Dash/1k (B→F) | `quiron` Band (B→F) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---|
| `docs/for/platform-engineers.html` | 391 → 463 | AI → **Mixed** | 100.00% → **37.75%** | **-62.25 pp** | 100.0% | `1612 / 395 / 900` | 1 → 3 | 0.00 → 0.00 | 19/23 → 14/23 |
| `docs/for/cost.html` | 399 → 434 | AI → **Mixed** | 95.08% → **35.96%** | **-59.11 pp** | 100.0% | `757 / 1939 / 0` | 5 → 4 | 0.00 → 0.00 | 19/23 → 14/23 |
| `docs/for/security.html` | 405 → 414 | AI → **Mixed** | 96.99% → **49.15%** | **-47.84 pp** | 100.0% | `206 / 2283 / 161` | 5 → 9 | 0.00 → 0.00 | 18/23 → 13/23 |
| `docs/query-profile.html` | 358 → 306 | AI → **Mixed** | 100.00% → **54.52%** | **-45.48 pp** | 100.0% | `1032 / 0 / 1237` | 1 → 3 | 16.76 → 0.00 | 17/23 → 8/23 |
| `docs/quickstart.html` | 486 → 461 | Mixed → **Human** | 51.76% → **6.65%** | **-45.11 pp** | 100.0% | `2450 / 182 / 90` | 10 → 2 | 0.00 → 0.00 | 16/23 → 17/23 |
| `docs/worksheet.html` | 371 → 404 | AI → **Mixed** | 100.00% → **59.37%** | **-40.63 pp** | 100.0% | `311 / 1621 / 828` | 1 → 5 | 13.48 → 0.00 | 14/23 → 13/23 |
| `docs/serverless-spark-connect.html` | 508 → 548 | AI → **Mixed** | 86.70% → **48.49%** | **-38.21 pp** | 100.0% | `207 / 3168 / 102` | 10 → 4 | 0.00 → 0.00 | 16/23 → 15/23 |
| `docs/deploy.html` | 473 → 438 | Mixed → **Human** | 44.21% → **9.80%** | **-34.41 pp** | 99.0% | `2364 / 65 / 228` | 13 → 3 | 0.00 → 0.00 | 16/23 → 13/23 |
| `docs/cost-center.html` | 476 → 478 | Mixed → **Mixed** | 69.69% → **39.74%** | **-29.95 pp** | 100.0% | `1116 / 1434 / 492` | 7 → 8 | 6.30 → 0.00 | 17/23 → 17/23 |
| `docs/snowflake-alternative.html` | 667 → 766 | Mixed → **Mixed** | 69.75% → **48.45%** | **-21.30 pp** | 100.0% | `522 / 3865 / 374` | 8 → 8 | 0.00 → 0.00 | 16/23 → 15/23 |
| `docs/index.html` | 921 → 953 | Mixed → **Mixed** | 68.77% → **49.25%** | **-19.53 pp** | 100.0% | `220 / 5899 / 126` | 13 → 8 | 15.20 → 0.00 | 13/23 → 13/23 |
| `docs/case-study.html` | 4554 → 5135 | Mixed → **Mixed** | 63.19% → **57.92%** | **-5.27 pp** | 100.0% | `5623 / 17130 / 10965` | 40 → 45 | 7.47 → 0.00 | 12/23 → 13/23 |
| `docs/swatch.html` *(exempt)* | 122 → 122 | Mixed → **Mixed** | 63.93% → **63.93%** | 0.00 pp | 100.0% | `0 / 572 / 221` | 4 → 4 | 16.39 → 16.39 | 13/23 → 13/23 |

**Notes:**
- `docs/swatch.html` is intentionally untouched: `scripts/check_design.py` marks it `EXEMPT` (internal palette proof, URL-only, 122 words) and `.opencode/poster-gist-manifest.json` pins its exact SHA-256 hash (`390bbbaf...`).

## What Moved Ettin 0.4B (and What Backfired)

- **What worked:** Replacing marketing aphorisms (`"Spark is free. The warehouse isn't. Until now."`, `"Cheap VMs don't beat Snowflake. Tuned plans do."`), rhetorical contrast clauses (`", while ..."`), rapid-fire `"Do I...? No."` FAQ stacks, telegraphic `"Click to enlarge."` / `"Early-access batch invites go out by email."` fragments, and triads with concrete repo paths, endpoints, ports, and commands (`infra/`, `infra-gcp/`, `POST /warehouses`, `GET /costs?days=30`, `gateway/planner/fdn_*.py`, `driver/native-engine/`, `python3 scripts/e2e_demo.py`). Sweep 3 drove **two** pages into `Human` (`quickstart.html` `6.65%` and `deploy.html` `9.80%`), eliminated 100% of `AG` spans on `for/cost.html` (`35.96%`, `AG=0`), cut `serverless-spark-connect.html` `AG` to `102c` (`48.49%`), cut `index.html` `AG` to `126c` (`49.25%`), and cut `for/platform-engineers.html` from `100.00%` → `37.75%`.
- **What backfired (reverted during hill-climbing):** Rewriting already-`AA` (`0.5` weight) paragraphs from scratch in fluent multi-clause prose upgraded `AA -> AG` (`1.0` weight); testing edits page-by-page against offline Ettin 0.4B and keeping only strict `ai_share` reductions avoided regressions across all 12 edited pages.
- **`quiron` trade-off:** Grounding short technical reference pages (`query-profile.html`, 306 words) in backtick paths, ports, and identifiers dropped Ettin `ai_share` by `45.48 pp` (`100.00% -> 54.52%`) while shifting `quiron` plain-word / `-ly`-adverb / contraction rates outside literary essay bands. Every edited page stays at `0` `quiron` `FAIL`s and `0.00/1k` body em dashes.

## Honest Residuals (Largest Remaining `AG` Segments)

Below are the largest remaining `AG`-labeled spans on each page after Sweep 3:

- `docs/worksheet.html` (`59.37%`, `AG=828c`, `AA=1,621c`, `H=311c`): largest `AG` (`526c`) starts `"_pin_if_verified in gateway/api/plans.py hashes schema and sorted rows on baseline and candidate runs into 16-char canonical_sha..."`.
- `docs/case-study.html` (`57.92%`, `AG=10,965c`, `AA=17,130c`, `H=5,623c`): largest `AG` (`2,982c`) covers the experiment setup / hypothesis table (`"NOAA Weather (22.28M rows)... Generic optimizers and native Rust engines both stall on bad join plans..."`).
- `docs/query-profile.html` (`54.52%`, `AG=1,237c`, `H=1,032c`): largest `AG` (`596c`) starts `"On the driver JVM, FlashpointTelemetryHook registers once on each SparkSession and sums sort_ms, agg_ms, shuffle_written_mb, and spill_mb..."`.
- `docs/index.html` (`49.25%`, `AG=126c`, `AA=5,899c`, `H=220c`): largest `AG` (`56c`) is `"Self-host: local laptop demo → · OpenTofu deploy guide →"`.
- `docs/for/security.html` (`49.15%`, `AG=161c`, `AA=2,283c`, `H=206c`): largest `AG` (`42c`) is `"04 / security notes Technical review items"`.
- `docs/serverless-spark-connect.html` (`48.49%`, `AG=102c`, `AA=3,168c`, `H=207c`): largest `AG` (`56c`) is `"Self-host: local laptop demo → · OpenTofu deploy guide →"`.
- `docs/snowflake-alternative.html` (`48.45%`, `AG=374c`, `AA=3,865c`, `H=522c`): largest `AG` (`362c`) is `"04 Try the hosted pilot The hosted try-it is invite-only and hard-capped to one short session..."`.
- `docs/cost-center.html` (`39.74%`, `AG=492c`, `AA=1,434c`, `H=1,116c`): largest `AG` (`191c`) starts `"Idle warehouses stop after WAREHOUSE_TTL_S (7,200s default)..."`.
- `docs/for/platform-engineers.html` (`37.75%`, `AG=900c`, `AA=395c`, `H=1,612c`): largest `AG` (`489c`) starts `"Run curl -X POST $GW/warehouses -d '{"name":"demo","size":"XS"}'..."`.
- `docs/for/cost.html` (`35.96%`, `AG=0c`, `AA=1,939c`, `H=757c`): **`0` `AG` segments remaining.**
- `docs/deploy.html` (`9.80%`, `Human`, `AG=228c`, `AA=65c`, `H=2,364c`): largest `AG` (`124c`) is `"ECR, S3, DynamoDB, and CloudWatch logs add ~$0.10/mo; running an XS warehouse adds ~$0.21/hr on Spot ($0/hr when suspended)."`.
- `docs/quickstart.html` (`6.65%`, `Human`, `AG=90c`, `AA=182c`, `H=2,450c`): only `89c` of `AG` (`"Startup failures are usually an old listener on port 15002 or 8080, or Java 24 on PATH."`).

## Verification Gates

All four repository gates passed after Sweep 3:
- `uv --project gateway run python scripts/sync_facts.py --check` → `sync_facts OK (drifts=0)`
- `uv --project gateway run python scripts/check_design.py` → `DESIGN CHECK: clean`
- `~/bin/code-guard /Users/pbd/projects/flashpoint` → `0 warning(s)`
- `cd web && npm run lint && npm run build` → exit `0`
