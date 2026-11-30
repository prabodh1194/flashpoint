"""Telemetry-driven SQL plan synthesizer and drift-rollback policy."""

import json
import os
import sys
from typing import Any

from track_a.config import (
    MAX_BROADCAST_DIM_ROWS,
    MAX_ROLLBACK_LATENCY_MULT,
    MAX_ROLLBACK_SKEW_RATIO,
    MAX_ROLLBACK_SPILL_BYTES,
    MIN_VOLUME_RETENTION,
    MIN_ZONE_JACCARD,
    REGISTRY_PATH,
    ROOT_DIR,
    WINDOW_DAYS,
)
from track_a.models import DriftCheck, InvariantResult, RunTelemetry

_GW_DIR = os.path.join(ROOT_DIR, 'gateway')
if _GW_DIR not in sys.path:
    sys.path.insert(0, _GW_DIR)

from api.plan_llm import synthesize_plan  # noqa: E402

TOP_ZONES_LIMIT = 10
PRE_LOCKDOWN_END_DAY = 10


def _window_clause(day: int) -> str:
    start_day = max(1, day - WINDOW_DAYS + 1)
    return f'm.day BETWEEN {start_day} AND {day}'


def baseline_sql(day: int) -> str:
    """Return canonical rolling-window baseline query (Catalyst SortMergeJoin)."""
    return (
        'SELECT COALESCE(f.pu, -1) AS pu, COUNT(*) AS trips, '
        'ROUND(SUM(m.base_passenger_fare), 2) AS fare, ROUND(AVG(f.feb_avg_fare), 2) AS avg_feb '
        'FROM mar_fhvhv m LEFT JOIN feb_ref f '
        'ON m.PULocationID = f.pu AND m.DOLocationID = f.do_loc '
        'AND m.hr = f.hr AND m.min10 = f.min10 '
        f'WHERE {_window_clause(day)} GROUP BY COALESCE(f.pu, -1)'
    )


def faulty_llm_sql(day: int) -> str:
    """Return an unsafe LLM-like rewrite that drops unmatched corridors via INNER JOIN."""
    return (
        'SELECT COALESCE(f.pu, -1) AS pu, COUNT(*) AS trips, '
        'ROUND(SUM(m.base_passenger_fare), 2) AS fare, ROUND(AVG(f.feb_avg_fare), 2) AS avg_feb '
        'FROM mar_fhvhv m INNER JOIN feb_ref f '
        'ON m.PULocationID = f.pu AND m.DOLocationID = f.do_loc '
        'AND m.hr = f.hr AND m.min10 = f.min10 '
        f'WHERE {_window_clause(day)} GROUP BY COALESCE(f.pu, -1)'
    )


def bespoke_sql(day: int, explain_text: str = 'SortMergeJoin') -> str:
    """Delegate bespoke plan synthesis to gateway/api/plan_llm instead of templates."""
    plan = synthesize_plan(baseline_sql(day), explain_text, f'window_day={day}')
    return str(plan['bespoke_sql'])


def profile_pre_lockdown_zones(spark: Any) -> list[int]:
    """Capture top-10 pickup zones from March 1-10 pre-lockdown baseline."""
    rows = spark.sql(
        'SELECT PULocationID, COUNT(*) AS c FROM mar_fhvhv '
        f'WHERE day <= {PRE_LOCKDOWN_END_DAY} GROUP BY PULocationID '
        f'ORDER BY c DESC LIMIT {TOP_ZONES_LIMIT}'
    ).collect()
    return [int(r['PULocationID']) for r in rows]


def check_runtime_invariants(
    spark: Any,
    day: int,
    top_zones: list[int],
    pre_avg_daily_trips: float,
) -> InvariantResult:
    """Verify volume, hot-zone stability, and broadcast cardinality invariants."""
    daily_trips = int(spark.sql(f'SELECT COUNT(*) AS c FROM mar_fhvhv WHERE day = {day}').collect()[0]['c'])
    day_zones = {
        int(r['PULocationID'])
        for r in spark.sql(
            f'SELECT PULocationID, COUNT(*) AS c FROM mar_fhvhv WHERE day = {day} '
            f'GROUP BY PULocationID ORDER BY c DESC LIMIT {TOP_ZONES_LIMIT}'
        ).collect()
    }
    dim_rows = int(spark.sql('SELECT COUNT(*) AS c FROM feb_ref').collect()[0]['c'])
    base_set = set(top_zones)
    jaccard = len(base_set & day_zones) / max(len(base_set | day_zones), 1)
    vol_ratio = daily_trips / max(pre_avg_daily_trips, 1.0)
    passed = vol_ratio >= MIN_VOLUME_RETENTION and jaccard >= MIN_ZONE_JACCARD and dim_rows <= MAX_BROADCAST_DIM_ROWS
    return InvariantResult(
        passed=passed,
        daily_trips=daily_trips,
        volume_ratio=round(vol_ratio, 3),
        zone_jaccard=round(jaccard, 3),
        dim_rows=dim_rows,
    )


def should_rollback_telemetry(metrics: RunTelemetry, baseline_ms: float) -> DriftCheck:
    """Detect runtime performance, spill, or skew drift against pinned envelope."""
    if metrics.disk_spill_bytes > MAX_ROLLBACK_SPILL_BYTES:
        return DriftCheck(triggered=True, reason=f'spill={metrics.disk_spill_bytes}')
    if metrics.p99_p50_ratio > MAX_ROLLBACK_SKEW_RATIO:
        return DriftCheck(triggered=True, reason=f'p99_p50={metrics.p99_p50_ratio}')
    if metrics.wall_ms > baseline_ms * MAX_ROLLBACK_LATENCY_MULT:
        return DriftCheck(
            triggered=True,
            reason=f'wall_ms={metrics.wall_ms}>{baseline_ms * MAX_ROLLBACK_LATENCY_MULT:.1f}',
        )
    return DriftCheck(triggered=False, reason='ok')


def save_registry(state: dict[str, Any]) -> None:
    """Persist the Track A plan registry artifact to local disk."""
    os.makedirs(os.path.dirname(REGISTRY_PATH), exist_ok=True)
    with open(REGISTRY_PATH, 'w') as fh:
        json.dump(state, fh, indent=2)
