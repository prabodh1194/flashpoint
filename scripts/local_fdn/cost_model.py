"""Real amazon-science/redset serverless trace replay & 60s wakeup cost model (#80)."""

import os
import urllib.request
from dataclasses import dataclass

import duckdb

REDSET_URL = 'https://redshift-downloads.s3.amazonaws.com/redset/serverless/parts/0.parquet'
REDSET_PQ = '/tmp/flashpoint-hf/redset_part0.parquet'
SF_XS_HR_USD = 2.00
SF_SMALL_HR_USD = 4.00
SF_MED_HR_USD = 8.00
SF_MIN_BILL_S = 60.0
FP_GEAR1_HR_USD = 0.169
FP_GEAR2_16VCPU_HR_USD = 0.55  # Trap 5 real GCP 16-vCPU burn rate
GEAR1_MAX_MB = 50_000.0
DIIT_REFRESH_S = 18.0
PUSH_SCAN_FRAC = 0.25  # Pruned scan duration fraction vs full join+agg
SECONDS_PER_HOUR = 3600.0
MS_PER_S = 1000.0

REDSET_SELECT_SQL = f"""
WITH ordered AS (
  SELECT instance_id, arrival_timestamp,
         CAST(execution_duration_ms AS DOUBLE) / 1000.0 AS exec_s,
         mbytes_scanned, mbytes_spilled, num_joins,
         EXTRACT(EPOCH FROM arrival_timestamp - LAG(arrival_timestamp)
                 OVER (PARTITION BY instance_id ORDER BY arrival_timestamp)) AS gap_s
  FROM read_parquet('{REDSET_PQ}')
  WHERE query_type = 'select' AND was_aborted = 0 AND was_cached = 0 AND mbytes_scanned > 0
)
SELECT COUNT(*) AS q_cnt,
       SUM(CASE WHEN mbytes_spilled > 0 THEN 1 ELSE 0 END) AS spilled_cnt,
       SUM(CASE WHEN gap_s IS NULL OR gap_s >= {SF_MIN_BILL_S} THEN 1 ELSE 0 END) AS wakeups,
       SUM(CASE WHEN mbytes_spilled > 0
                THEN GREATEST(exec_s, CASE WHEN gap_s IS NULL OR gap_s >= {SF_MIN_BILL_S} THEN {SF_MIN_BILL_S} ELSE exec_s END) * ({SF_MED_HR_USD} / {SECONDS_PER_HOUR})
                ELSE GREATEST(exec_s, CASE WHEN gap_s IS NULL OR gap_s >= {SF_MIN_BILL_S} THEN {SF_MIN_BILL_S} ELSE exec_s END) * ({SF_SMALL_HR_USD} / {SECONDS_PER_HOUR})
           END) AS mode1_usd,
       SUM(GREATEST(exec_s * {PUSH_SCAN_FRAC}, CASE WHEN gap_s IS NULL OR gap_s >= {SF_MIN_BILL_S} THEN {SF_MIN_BILL_S} ELSE exec_s * {PUSH_SCAN_FRAC} END) * ({SF_XS_HR_USD} / {SECONDS_PER_HOUR})
           + exec_s * (CASE WHEN mbytes_scanned < {GEAR1_MAX_MB} THEN {FP_GEAR1_HR_USD} ELSE {FP_GEAR2_16VCPU_HR_USD} END / {SECONDS_PER_HOUR})) AS mode2_usd,
       SUM(exec_s * (CASE WHEN mbytes_scanned < {GEAR1_MAX_MB} THEN {FP_GEAR1_HR_USD} ELSE {FP_GEAR2_16VCPU_HR_USD} END / {SECONDS_PER_HOUR})) AS fp_only_usd,
       COUNT(DISTINCT CAST(instance_id AS VARCHAR) || '_' || CAST(FLOOR(EXTRACT(EPOCH FROM arrival_timestamp) / 900) AS BIGINT)) AS active_15m_windows
FROM ordered
"""


@dataclass(frozen=True, kw_only=True)
class RedsetReplayResult:
    total_trace_rows: int
    select_queries: int
    spilled_queries: int
    idle_wakeups: int
    active_15m_windows: int
    mode1_fdn_usd: float
    mode2_pushdown_usd: float
    mode3_inbox_usd: float
    savings_x: float


def _ensure_redset() -> None:
    os.makedirs(os.path.dirname(REDSET_PQ), exist_ok=True)
    if not os.path.exists(REDSET_PQ) or os.path.getsize(REDSET_PQ) == 0:
        urllib.request.urlretrieve(REDSET_URL, REDSET_PQ)  # noqa: S310


def replay_redset_trace() -> RedsetReplayResult:
    """Replay real amazon-science/redset serverless Parquet traces through Modes 1, 2, 3."""
    _ensure_redset()
    con = duckdb.connect(':memory:')
    total_rows = int(con.execute(f"SELECT COUNT(*) FROM read_parquet('{REDSET_PQ}')").fetchone()[0])
    row = con.execute(REDSET_SELECT_SQL).fetchone()
    con.close()
    q_cnt, spilled, wakeups, m1, m2, fp_only, windows = (
        int(row[0]), int(row[1]), int(row[2]), float(row[3]), float(row[4]), float(row[5]), int(row[6]),
    )
    diit_sync_usd = windows * (max(DIIT_REFRESH_S, SF_MIN_BILL_S) / SECONDS_PER_HOUR) * SF_XS_HR_USD
    m3 = diit_sync_usd + fp_only
    return RedsetReplayResult(
        total_trace_rows=total_rows, select_queries=q_cnt, spilled_queries=spilled,
        idle_wakeups=wakeups, active_15m_windows=windows,
        mode1_fdn_usd=round(m1, 2), mode2_pushdown_usd=round(m2, 2),
        mode3_inbox_usd=round(m3, 2), savings_x=round(m1 / m3, 2),
    )


def format_redset_section(r: RedsetReplayResult) -> list[str]:
    """Render real Redset trace replay summary as Markdown."""
    return [
        '## 2. Real `amazon-science/redset` Serverless Trace Replay (`parts/0.parquet`)',
        '',
        f'- Replayed **{r.select_queries:,}** non-cached analytical `SELECT` queries (from `{r.total_trace_rows:,}` real trace rows; **{r.spilled_queries:,}** spilled to disk, **{r.idle_wakeups:,}** >60s idle wakeups across **{r.active_15m_windows:,}** active 15-min instance windows).',
        '- Exact arrival-gap 60s wakeup billing + Gear-1 (`$0.169/hr`, `<50 GB`) / Gear-2 (`$0.55/hr`, `>=50 GB`) router:',
        '',
        '| Execution Mode | Replayed Fleet Cost (USD) | vs Mode 1 (Native FDN) |',
        '|---|---:|---:|',
        f'| Mode 1: Native FDN (SF Small `$4/hr` / Medium `$8/hr` on spill) | **${r.mode1_fdn_usd:.2f}** | 1.00x |',
        f'| Mode 2: Per-Query XS Pushdown + Flashpoint Join | **${r.mode2_pushdown_usd:.2f}** | {round(r.mode1_fdn_usd / r.mode2_pushdown_usd, 2)}x |',
        f'| Mode 3: 15-min DIIT Shadow Inbox + Flashpoint Router | **${r.mode3_inbox_usd:.2f}** | **{r.savings_x}x cheaper** |',
        '',
    ]
