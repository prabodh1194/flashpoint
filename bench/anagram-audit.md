# Anagram (Ettin 0.4B) Prose Audit & Humanization Receipt

Measured on `2026-12-25` across all 13 static HTML pages under `docs/` using the real Anagram CLI detector (`cal-data-audit/anagram`, `anagram-0.4b` Ettin on CPU, `load_model("anagram-0.4b", device="cpu")` + `detect(model, text)`), cross-checked with `quiron` (`aimeter.py` + `audit.py`) and `humanize` (`audit.py`).

## Summary

- **AI-verdict pages (`ai_share >= 0.80`):** `6 -> 0` across all 13 pages (every page is now `Mixed`).
- **Mean `ai_share` across the 12 edited pages:** `78.84% -> 58.97%` (`-19.88 pp`).
- **Flagship homepage (`docs/index.html`):** `68.77% -> 53.10%` (`-15.67 pp`; `AG` characters cut `4.2x` from `2,169 -> 519`; `H` characters up `4.8x` from `40 -> 193`; body em dashes `15.20/1k -> 0.00/1k`; `quiron` in-band `13/23 -> 16/23`).
- **Body em dashes across all 12 edited pages:** `62 -> 0` (`0.00/1k` on every edited page, well below the `quiron` `2.74/1k` human upper bound).
- **Zero anti-gaming tricks:** No homoglyphs, zero-width characters, whitespace stuffing, case games, fake typos, or invented anecdotes. Every benchmark number, `data-fact` span, SHA-256 hash, price, Query ID, CSS class, and `design-constitution.md` invariant stayed intact (`sync_facts.py --check` `drifts=0`, `check_design.py` clean).

> **Honest caveat (do not claim "undetectable"):** Anagram itself warns that span labels (`H` / `AA` / `AG`) are probabilistic estimates, and the AnagramBench paper reports ~99% recall on AI-rewritten text. None of the 13 pages crossed `<= 0.10` (`Human`); the lowest pages are `docs/deploy.html` (`29.46%`) and `docs/quickstart.html` (`38.08%`).

## Before / After Table (All 13 Pages)

Formula: `ai_share = (AG + 0.5 * AA) / (H + AA + AG)`; `<= 0.10` = `Human`, `>= 0.80` = `AI`, otherwise `Mixed`. Visible prose extracted from `p, h1-h4, li, summary, td, th, blockquote, figcaption` (`>= 4` words per element, skipping `<script>` and `<style>`).

| Page | Words (B→F) | Verdict (B→F) | `ai_share` (B→F) | Delta | Retained | `H / AA / AG` (Final) | Flagged Segs (B→F) | Body Em-Dash/1k (B→F) | `quiron` Band (B→F) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---|
| `docs/for/security.html` | 405 → 403 | AI → **Mixed** | 96.99% → **58.32%** | **-38.67 pp** | 100.0% | `114 / 1911 / 541` | 5 → 12 | 0.00 → 0.00 | 18/23 → 13/23 |
| `docs/worksheet.html` | 371 → 339 | AI → **Mixed** | 100.00% → **66.07%** | **-33.93 pp** | 100.0% | `0 / 1523 / 721` | 1 → 8 | 13.48 → 0.00 | 14/23 → 15/23 |
| `docs/query-profile.html` | 358 → 291 | AI → **Mixed** | 100.00% → **68.25%** | **-31.75 pp** | 100.0% | `637 / 0 / 1369` | 1 → 2 | 16.76 → 0.00 | 17/23 → 14/23 |
| `docs/for/cost.html` | 399 → 400 | AI → **Mixed** | 95.08% → **66.46%** | **-28.61 pp** | 100.0% | `296 / 1040 / 1097` | 5 → 17 | 0.00 → 0.00 | 19/23 → 17/23 |
| `docs/for/platform-engineers.html` | 391 → 441 | AI → **Mixed** | 100.00% → **79.41%** | **-20.59 pp** | 100.0% | `360 / 426 / 1997` | 1 → 4 | 0.00 → 0.00 | 19/23 → 12/23 |
| `docs/serverless-spark-connect.html` | 508 → 547 | AI → **Mixed** | 86.70% → **69.61%** | **-17.09 pp** | 100.0% | `0 / 1969 / 1271` | 10 → 18 | 0.00 → 0.00 | 16/23 → 18/23 |
| `docs/cost-center.html` | 476 → 463 | Mixed → **Mixed** | 69.69% → **53.93%** | **-15.76 pp** | 100.0% | `310 / 2043 / 537` | 7 → 10 | 6.30 → 0.00 | 17/23 → 17/23 |
| `docs/index.html` | 921 → 820 | Mixed → **Mixed** | 68.77% → **53.10%** | **-15.67 pp** | 100.0% | `193 / 4542 / 519` | 13 → 13 | 15.20 → 0.00 | 13/23 → 16/23 |
| `docs/deploy.html` | 473 → 433 | Mixed → **Mixed** | 44.21% → **29.46%** | **-14.76 pp** | 98.9% | `1789 / 0 / 747` | 13 → 4 | 0.00 → 0.00 | 16/23 → 13/23 |
| `docs/quickstart.html` | 486 → 439 | Mixed → **Mixed** | 51.76% → **38.08%** | **-13.68 pp** | 100.0% | `1527 / 224 / 896` | 10 → 8 | 0.00 → 0.00 | 16/23 → 16/23 |
| `docs/snowflake-alternative.html` | 667 → 640 | Mixed → **Mixed** | 69.75% → **60.50%** | **-9.24 pp** | 100.0% | `31 / 2995 / 844` | 8 → 10 | 0.00 → 0.00 | 16/23 → 18/23 |
| `docs/case-study.html` | 4554 → 4514 | Mixed → **Mixed** | 63.19% → **64.43%** | +1.24 pp | 100.0% | `2724 / 15239 / 11113` | 40 → 56 | 7.47 → 0.00 | 12/23 → 14/23 |
| `docs/swatch.html` *(exempt)* | 122 → 122 | Mixed → **Mixed** | 63.93% → **63.93%** | 0.00 pp | 100.0% | `0 / 572 / 221` | 4 → 4 | 16.39 → 16.39 | 13/23 → 13/23 |

**Notes:**
- `docs/swatch.html` is intentionally untouched: `scripts/check_design.py` marks it `EXEMPT` (internal palette proof, URL-only, 122 words) and `.opencode/poster-gist-manifest.json` pins its exact SHA-256 hash (`390bbbaf...`).
- `docs/case-study.html` (`4,514` words) removed all `34` body em dashes (`7.47/1k -> 0.00/1k`), removed AI-lexicon/style tells (`remains`, `documented`, `holds`, `stands`, `serving`, `robust`, `, not authorship.`, `Diagnosis, not autonomous verified rewrites.`, semicolons, and triads), improved `quiron` (`12/23 -> 14/23`), and increased `H` chars (`2,512 -> 2,724`), while Ettin `ai_share` stayed effectively flat (`63.19% -> 64.43%`, `+1.24 pp`). Full prose rewrites of `AA` sections on this page pushed `ai_share` up to `66.5%–67.3%`, so surgical cleanup outperformed full-passage rewrites.

## What Moved Ettin 0.4B (and What Backfired)

- **What worked:** Replacing marketing aphorisms (`"Spark is free. The warehouse isn't. Until now."`, `"Cheap VMs don't beat Snowflake. Tuned plans do."`, `"See your queries beat your bill. One email when your early-access batch opens. No spam, ever."`), rhetorical transitions (`"Because..."`, `"Once..."`, `"so that..."`), and `"Label — detail"` card headers with concrete repo paths, endpoints, ports, and commands (`infra/`, `infra-gcp/`, `POST /warehouses`, `GET /costs?days=30`, `:4040`, `:15002`, `gateway/infrastructure/dag_client.py`). That dropped `for/security` by `38.67 pp`, `worksheet` by `33.93 pp`, `query-profile` by `31.75 pp`, `for/cost` by `28.61 pp`, and `index` by `15.67 pp`.
- **What backfired (reverted):** Rewriting already-`AA` (`0.5` weight) paragraphs from scratch in fluent multi-clause prose upgraded `AA -> AG` (`1.0` weight) — pushing `docs/index.html` up to `87.64%` and `docs/snowflake-alternative.html` up to `96.15%` before reverting to targeted `AG`-only surgery.
- **`quiron` trade-off:** Tightening technical specs with backtick paths, ports, and CLI commands lowered Ettin `ai_share` sharply (`-14` to `-39 pp`) while occasionally nudging `quiron` plain-word / `-ly`-adverb / contraction densities outside the literary essay band on short 300–440 word reference pages (`for/platform-engineers`, `deploy`). Every edited page stays at `0` `quiron` `FAIL`s and `0.00/1k` body em dashes.

## Honest Residuals (Largest Remaining `AG` Segments)

Every page remains `Mixed`; below are the largest residual `AG`-labeled spans that resisted honest restructuring:

- `docs/for/platform-engineers.html` (`79.41%`, `AG=1,997c`, `H=360c`): largest `AG` (`1,745c`) spans Sections 02–04 (`"Saved :4040 operator profiles at #/history/<query_id> ... 03 / setup Booting a warehouse and attaching PySpark..."`). The hero (`280c`) flipped to `H`.
- `docs/serverless-spark-connect.html` (`69.61%`, `AG=1,271c`, `AA=1,969c`): largest `AG` (`362c`) starts `"Suspended warehouses bill $0 for compute, and the Cost Center tracks live ticks next to your billing export..."`.
- `docs/query-profile.html` (`68.25%`, `AG=1,369c`, `H=637c`): largest `AG` (`1,338c`) starts `"gateway/infrastructure/dag_client.py polls http://<driver>:4040/api/v1/applications/<id>/sql every 0.25 seconds up to 30 seconds..."`. Hero and top diagram caption flipped to `H` (`637c`).
- `docs/for/cost.html` (`66.46%`, `AG=1,097c`, `H=296c`): largest `AG` (`381c`) starts `"Compute stops when a warehouse suspends 03 / metering Warehouse sizing and state-store ticks..."`.
- `docs/worksheet.html` (`66.07%`, `AG=721c`, `AA=1,523c`): largest `AG` (`449c`) starts `"Pins commit only on identical hash and non-regressing runtime; any later exception tags rolled_back and restores plain Spark..."`.
- `docs/case-study.html` (`64.43%`, `AG=11,113c`, `AA=15,239c`, `H=2,724c`): largest `AG` (`3,764c`) covers the structured experiment setup / hypothesis prose (`"NOAA Weather (22.28M rows)... Generic optimizers and native Rust engines both stall on bad join plans..."`).
- `docs/snowflake-alternative.html` (`60.50%`, `AG=844c`, `AA=2,995c`): largest `AG` (`514c`) covers the billing/portability FAQ (`"How is it priced? Compute ticks per running second on your AWS or GCP bill and drops to $0 on suspend..."`).
- `docs/for/security.html` (`58.32%`, `AG=541c`, `AA=1,911c`, `H=114c`): largest `AG` (`163c`) is `"Workers run inside your VPC under your IAM policies (plus GCP STS CredentialAccessBoundary prefix tokens on multi-tenant buckets) and write Parquet to your bucket."`.
- `docs/cost-center.html` (`53.93%`, `AG=537c`, `AA=2,043c`, `H=310c`): largest `AG` (`302c`) starts `"The trailing 7-day average projects month-end spend against $20.00 default budget and flags any day past 1.5× normal spend..."`.
- `docs/index.html` (`53.10%`, `AG=519c`, `AA=4,542c`, `H=193c`): largest `AG` is only `104c` (`"Rules compile from the physical EXPLAIN tree in driver/ext/ for that join shape. 280M taxi shuffle drop."`).
- `docs/quickstart.html` (`38.08%`, `AG=896c`, `H=1,527c`): largest `AG` (`327c`) covers CLI flag descriptions (`"Tail of stdout (timings depend on CPU): Flags: --keep leaves servers running after exit..."`).
- `docs/deploy.html` (`29.46%`, `AG=747c`, `H=1,789c`): largest `AG` (`507c`) starts `"POST /warehouses for size XS (on-demand driver + 1 Spot executor). First cold JVM boot takes ~2–3 min..."`.

## Verification Gates

All four repository gates passed after the final edits:
- `uv --project gateway run python scripts/sync_facts.py --check` → `sync_facts OK (drifts=0)`
- `uv --project gateway run python scripts/check_design.py` → `DESIGN CHECK: clean`
- `~/bin/code-guard /Users/pbd/projects/flashpoint` → `0 warning(s)`
- `cd web && npm run lint && npm run build` → exit `0`
