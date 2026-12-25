# Anagram (Ettin 0.4B) Prose Audit & Humanization Receipt

Measured on `2026-12-25` across all 13 static HTML pages under `docs/` using the real Anagram CLI detector (`cal-data-audit/anagram`, `anagram-0.4b` Ettin on CPU, `load_model("anagram-0.4b", device="cpu")` + `detect(model, text)`), cross-checked with `quiron` (`aimeter.py` + `audit.py`) and `humanize` (`audit.py`).

## Summary (Baseline → Sweep 2 Final)

- **Verdicts across all 13 pages:** `6 AI / 7 Mixed / 0 Human` → **`0 AI / 12 Mixed / 1 Human`** (`docs/quickstart.html` reached **`6.65%` `Human`**).
- **Mean `ai_share` across the 12 edited pages:** `78.84%` → **`50.40%`** (**`-28.44 pp`**).
- **Flagship homepage (`docs/index.html`):** `68.77%` → **`51.68%`** (`-17.10 pp`; `AG` characters cut **`7.4×`** from `2,169` → `293`; `H` characters up `2.9×` from `40` → `114`; body em dashes `15.20/1k` → `0.00/1k`; `quiron` in-band `13/23` → `16/23`).
- **Body em dashes across all 12 edited pages:** `62` → **`0`** (`0.00/1k` on every edited page, below `quiron`'s `2.74/1k` human upper bound).
- **Zero anti-gaming tricks:** No homoglyphs, zero-width characters, whitespace stuffing, case games, fake typos, or invented anecdotes. Every benchmark number, `data-fact` span, SHA-256 hash, price, Query ID, CSS class, and `design-constitution.md` invariant stayed intact (`sync_facts.py --check` `drifts=0`, `check_design.py` clean).

> **Honest caveat (do not claim "undetectable"):** Anagram itself warns that span labels (`H` / `AA` / `AG`) are probabilistic estimates, and AnagramBench reports ~99% recall on AI-rewritten text. One page (`docs/quickstart.html`, `6.65%`) reached `Human` (`<= 0.10`); the other 11 edited pages sit in `Mixed` (`24.53%` to `68.25%`).

## Before / After Table (All 13 Pages)

Formula: `ai_share = (AG + 0.5 * AA) / (H + AA + AG)`; `<= 0.10` = `Human`, `>= 0.80` = `AI`, otherwise `Mixed`. Visible prose extracted from `p, h1-h4, li, summary, td, th, blockquote, figcaption` (`>= 4` words per element, skipping `<script>` and `<style>`).

| Page | Words (B→F) | Verdict (B→F) | `ai_share` (B→F) | Delta | Retained | `H / AA / AG` (Final) | Flagged Segs (B→F) | Body Em-Dash/1k (B→F) | `quiron` Band (B→F) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---|
| `docs/quickstart.html` | 486 → 461 | Mixed → **Human** | 51.76% → **6.65%** | **-45.11 pp** | 100.0% | `2450 / 182 / 90` | 10 → 2 | 0.00 → 0.00 | 16/23 → 17/23 |
| `docs/for/cost.html` | 399 → 410 | AI → **Mixed** | 95.08% → **50.44%** | **-44.64 pp** | 100.0% | `579 / 1334 / 601` | 5 → 8 | 0.00 → 0.00 | 19/23 → 14/23 |
| `docs/for/security.html` | 405 → 403 | AI → **Mixed** | 96.99% → **58.32%** | **-38.67 pp** | 100.0% | `114 / 1911 / 541` | 5 → 12 | 0.00 → 0.00 | 18/23 → 13/23 |
| `docs/worksheet.html` | 371 → 333 | AI → **Mixed** | 100.00% → **62.25%** | **-37.75 pp** | 100.0% | `0 / 1652 / 536` | 1 → 7 | 13.48 → 0.00 | 14/23 → 15/23 |
| `docs/serverless-spark-connect.html` | 508 → 497 | AI → **Mixed** | 86.70% → **51.54%** | **-35.16 pp** | 100.0% | `114 / 2731 / 208` | 10 → 3 | 0.00 → 0.00 | 16/23 → 17/23 |
| `docs/for/platform-engineers.html` | 391 → 454 | AI → **Mixed** | 100.00% → **67.29%** | **-32.71 pp** | 100.0% | `726 / 395 / 1702` | 1 → 8 | 0.00 → 0.00 | 19/23 → 14/23 |
| `docs/query-profile.html` | 358 → 291 | AI → **Mixed** | 100.00% → **68.25%** | **-31.75 pp** | 100.0% | `637 / 0 / 1369` | 1 → 2 | 16.76 → 0.00 | 17/23 → 14/23 |
| `docs/snowflake-alternative.html` | 667 → 660 | Mixed → **Mixed** | 69.75% → **48.91%** | **-20.83 pp** | 100.0% | `114 / 3866 / 27` | 8 → 3 | 0.00 → 0.00 | 16/23 → 17/23 |
| `docs/deploy.html` | 473 → 428 | Mixed → **Mixed** | 44.21% → **24.53%** | **-19.69 pp** | 98.9% | `1777 / 274 / 485` | 13 → 7 | 0.00 → 0.00 | 16/23 → 13/23 |
| `docs/cost-center.html` | 476 → 461 | Mixed → **Mixed** | 69.69% → **50.59%** | **-19.10 pp** | 100.0% | `224 / 2416 / 258` | 7 → 10 | 6.30 → 0.00 | 17/23 → 17/23 |
| `docs/index.html` | 921 → 835 | Mixed → **Mixed** | 68.77% → **51.68%** | **-17.10 pp** | 100.0% | `114 / 4928 / 293` | 13 → 11 | 15.20 → 0.00 | 13/23 → 16/23 |
| `docs/case-study.html` | 4554 → 4514 | Mixed → **Mixed** | 63.19% → **64.43%** | +1.24 pp | 100.0% | `2724 / 15239 / 11113` | 40 → 56 | 7.47 → 0.00 | 12/23 → 14/23 |
| `docs/swatch.html` *(exempt)* | 122 → 122 | Mixed → **Mixed** | 63.93% → **63.93%** | 0.00 pp | 100.0% | `0 / 572 / 221` | 4 → 4 | 16.39 → 16.39 | 13/23 → 13/23 |

**Notes:**
- `docs/swatch.html` is intentionally untouched: `scripts/check_design.py` marks it `EXEMPT` (internal palette proof, URL-only, 122 words) and `.opencode/poster-gist-manifest.json` pins its exact SHA-256 hash (`390bbbaf...`).
- `docs/case-study.html` (`4,514` words) removed all `34` body em dashes (`7.47/1k -> 0.00/1k`), removed AI-lexicon/style tells (`remains`, `documented`, `holds`, `stands`, `serving`, `robust`, `, not authorship.`, `Diagnosis, not autonomous verified rewrites.`, semicolons, and triads), improved `quiron` (`12/23 -> 14/23`), and increased `H` chars (`2,512 -> 2,724`), while Ettin `ai_share` stayed near baseline (`63.19% -> 64.43%`, `+1.24 pp`). Full rewrites of its `AA` sections increased `AG` (`66.5%–67.3%`), so surgical cleanup outperformed full-passage rewrites.

## What Moved Ettin 0.4B (and What Backfired)

- **What worked:** Replacing marketing aphorisms (`"Spark is free. The warehouse isn't. Until now."`, `"Cheap VMs don't beat Snowflake. Tuned plans do."`, `"See your queries beat your bill."`), rhetorical contrast clauses (`", while ..."`, `"so you don't need..."`), triads, and `"Label — detail"` card headers with concrete repo paths, endpoints, ports, and commands (`infra/`, `infra-gcp/`, `POST /warehouses`, `GET /costs?days=30`, `:4040`, `:15002`, `gateway/infrastructure/dag_client.py`). Sweep 2 drove `quickstart.html` all the way to **`6.65%` (`Human`)**, `deploy.html` to **`24.53%`**, cut `snowflake-alternative.html` `AG` by `60×` (`1,629c -> 27c`), and cut `index.html` `AG` by `7.4×` (`2,169c -> 293c`).
- **What backfired (reverted):** Rewriting already-`AA` (`0.5` weight) paragraphs from scratch in fluent multi-clause prose upgraded `AA -> AG` (`1.0` weight) — pushing `docs/index.html` to `87.64%` and `docs/snowflake-alternative.html` to `96.15%` before reverting to targeted `AG`-only edits. Every Sweep 2 edit that regressed a page (such as an earlier `for/security.html` edit that bounced `58.32% -> 64.74%`) was immediately reverted.
- **`quiron` trade-off:** Grounding short reference pages in backtick paths, ports, and commands dropped Ettin `ai_share` by `17` to `45 pp` while occasionally pushing `quiron` plain-word / `-ly`-adverb / contraction rates outside the literary essay band on 300–450 word pages. Every edited page stays at `0` `quiron` `FAIL`s and `0.00/1k` body em dashes.

## Honest Residuals (Largest Remaining `AG` Segments)

Below are the largest remaining `AG`-labeled spans on every page after Sweep 2:

- `docs/query-profile.html` (`68.25%`, `AG=1,369c`, `H=637c`): largest `AG` (`1,338c`) starts `"gateway/infrastructure/dag_client.py polls http://<driver>:4040/api/v1/applications/<id>/sql every 0.25 seconds up to 30 seconds..."`. Hero and top diagram caption flipped to `H` (`637c`).
- `docs/for/platform-engineers.html` (`67.29%`, `AG=1,702c`, `AA=395c`, `H=726c`): largest `AG` (`1,015c`) spans Sections 02–03 (`"02 / layout What infra/ and infra-gcp/ add Long-lived EMR or Dataproc nodes shared by notebooks..."`).
- `docs/case-study.html` (`64.43%`, `AG=11,113c`, `AA=15,239c`, `H=2,724c`): largest `AG` (`3,764c`) covers the experiment setup / hypothesis prose (`"NOAA Weather (22.28M rows)... Generic optimizers and native Rust engines both stall on bad join plans..."`).
- `docs/worksheet.html` (`62.25%`, `AG=536c`, `AA=1,652c`): largest `AG` (`306c`) starts `"See Query profile for :4040 operator trees or Cost center for per-second warehouse meters..."`.
- `docs/for/security.html` (`58.32%`, `AG=541c`, `AA=1,911c`, `H=114c`): largest `AG` (`163c`) is `"Workers run inside your VPC under your IAM policies (plus GCP STS CredentialAccessBoundary prefix tokens on multi-tenant buckets) and write Parquet to your bucket."`.
- `docs/index.html` (`51.68%`, `AG=293c`, `AA=4,928c`, `H=114c`): largest `AG` is `100c` (`"Early-access batch invites go out by email. Self-host: local laptop demo → · OpenTofu deploy guide →"`).
- `docs/serverless-spark-connect.html` (`51.54%`, `AG=208c`, `AA=2,731c`, `H=114c`): largest `AG` (`205c`) is `"You pay AWS or GCP directly per compute-second while a warehouse is up ($0 compute when suspended), and GET /costs shows live meters next to your billing export. Early-access batch..."`.
- `docs/cost-center.html` (`50.59%`, `AG=258c`, `AA=2,416c`, `H=224c`): largest `AG` (`100c`) is the waitlist footer note (`"Early-access batch invites go out by email..."`).
- `docs/for/cost.html` (`50.44%`, `AG=601c`, `AA=1,334c`, `H=579c`): largest `AG` (`272c`) starts `"Pre-purchased credit packs ($2–$4/hr list + 60s wakeup floor)..."`.
- `docs/snowflake-alternative.html` (`48.91%`, `AG=27c`, `AA=3,866c`, `H=114c`): only `27c` of `AG` left (`"04 Try the hosted pilot"`).
- `docs/deploy.html` (`24.53%`, `AG=485c`, `AA=274c`, `H=1,777c`): largest `AG` (`221c`) is `"Daily spend: Cost Explorer filtered by Project=flashpoint and merged with live per-warehouse meters for today..."`.
- `docs/quickstart.html` (`6.65%`, `Human`, `AG=90c`, `AA=182c`, `H=2,450c`): only `89c` of `AG` (`"Startup failures are usually an old listener on port 15002 or 8080, or Java 24 on PATH."`).

## Verification Gates

All four repository gates passed after Sweep 2:
- `uv --project gateway run python scripts/sync_facts.py --check` → `sync_facts OK (drifts=0)`
- `uv --project gateway run python scripts/check_design.py` → `DESIGN CHECK: clean`
- `~/bin/code-guard /Users/pbd/projects/flashpoint` → `0 warning(s)`
- `cd web && npm run lint && npm run build` → exit `0`
