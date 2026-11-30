"""Training, synthesis, benchmark, and drift-rollback phase runners for Track A."""

import time
from dataclasses import asdict
from typing import Any

from track_a.config import BENCH_DAYS, TRAIN_DAYS
from track_a.models import PlanRegistry, RunRecord, RunTelemetry
from track_a.synthesizer import (
    baseline_sql,
    bespoke_sql,
    check_runtime_invariants,
    faulty_llm_sql,
    profile_pre_lockdown_zones,
    save_registry,
    should_rollback_telemetry,
)
from track_a.telemetry import collect_run_telemetry, snapshot_watermarks
from track_a.verifier import verify_and_promote, verify_equivalence

MS_PER_SEC = 1000.0
PRE_LOCKDOWN_END_DAY = 10
SAMPLE_VERIFY_DAYS = [5, 8, 10]


def timed_run(spark: Any, app_id: str, sql: str) -> RunTelemetry:
    """Execute SQL and return Spark UI telemetry + wall time."""
    marks = snapshot_watermarks(app_id)
    t0 = time.perf_counter()
    rows = spark.sql(sql).collect()
    wall_ms = (time.perf_counter() - t0) * MS_PER_SEC
    return collect_run_telemetry(app_id, marks, wall_ms, len(rows))


def run_training_phase(spark: Any, app_id: str) -> list[RunRecord]:
    """Run Days 5..10 on baseline Catalyst+AQE and log telemetry."""
    runs = [
        RunRecord(phase='train_baseline', day=day, telemetry=timed_run(spark, app_id, baseline_sql(day)))
        for day in TRAIN_DAYS
    ]
    avg_ms = sum(r.telemetry.wall_ms for r in runs) / len(runs)
    print(f'[1/4] March 5-10 baseline avg={avg_ms:.1f}ms')
    return runs


def run_synthesis_phase(
    spark: Any,
    app_id: str,
    train_avg_ms: float,
    pre_avg_daily_trips: float,
) -> PlanRegistry:
    """Synthesize broadcast rewrite, reject unsafe SQL, and verify equivalence."""
    top_zones = profile_pre_lockdown_zones(spark)
    unsafe = verify_equivalence(spark, faulty_llm_sql, SAMPLE_VERIFY_DAYS)
    sample_tel = timed_run(spark, app_id, bespoke_sql(PRE_LOCKDOWN_END_DAY))
    promo = verify_and_promote(spark, SAMPLE_VERIFY_DAYS, train_avg_ms, sample_tel.wall_ms)
    registry = PlanRegistry(
        top_zones=top_zones,
        pre_avg_daily_trips=pre_avg_daily_trips,
        unsafe_rejected=not unsafe.ok,
        promotion=promo,
        status=promo.status,
    )
    save_registry(asdict(registry))
    print(f'[2/4] top_zones={top_zones[:5]} unsafe_rejected={not unsafe.ok} speedup={promo.speedup}x')
    return registry


def _bench_single_day(
    spark: Any,
    app_id: str,
    day: int,
    registry: PlanRegistry,
) -> list[RunRecord]:
    inv = check_runtime_invariants(spark, day, registry.top_zones, registry.pre_avg_daily_trips)
    base = timed_run(spark, app_id, baseline_sql(day))
    besp = timed_run(spark, app_id, bespoke_sql(day))
    eq = verify_equivalence(spark, bespoke_sql, [day])
    print(
        f'[3/4] Mar {day}: base={base.wall_ms:.1f}ms (shuf={base.shuffle_read_bytes}) '
        f'vs bespoke={besp.wall_ms:.1f}ms (shuf={besp.shuffle_read_bytes}) '
        f'sha={eq.digests[day][:12]} inv={inv.passed} eq={eq.ok}'
    )
    return [
        RunRecord(phase='bench_baseline', day=day, telemetry=base),
        RunRecord(
            phase='bench_bespoke', day=day, telemetry=besp, eq_ok=eq.ok,
            sha256=eq.digests[day], inv_passed=inv.passed,
            daily_trips=inv.daily_trips, volume_ratio=inv.volume_ratio, zone_jaccard=inv.zone_jaccard,
        ),
    ]


def run_benchmarks(spark: Any, app_id: str, registry: PlanRegistry) -> list[RunRecord]:
    """Compare baseline vs bespoke rewrite across March 11..14."""
    rows: list[RunRecord] = []
    for day in BENCH_DAYS:
        rows.extend(_bench_single_day(spark, app_id, day, registry))
    return rows


def drift_single_day(
    spark: Any,
    app_id: str,
    day: int,
    besp_avg_ms: float,
    registry: PlanRegistry,
) -> RunRecord:
    """Evaluate March 15..30 COVID regime shift and auto-rollback on drift."""
    inv = check_runtime_invariants(spark, day, registry.top_zones, registry.pre_avg_daily_trips)
    canary = timed_run(spark, app_id, bespoke_sql(day)) if not inv.passed else None
    drift = should_rollback_telemetry(canary, besp_avg_ms) if canary is not None else None
    rolled_back = (not inv.passed) or (drift is not None and drift.triggered)
    fallback = timed_run(spark, app_id, baseline_sql(day))
    if rolled_back:
        reason = drift.reason if drift is not None else 'invariant_failed'
        updated = PlanRegistry(
            top_zones=registry.top_zones, pre_avg_daily_trips=registry.pre_avg_daily_trips,
            unsafe_rejected=registry.unsafe_rejected, promotion=registry.promotion,
            status='ROLLED_BACK', rollback_day=day, rollback_reason=f'inv={inv.passed},{reason}',
        )
        save_registry(asdict(updated))
    print(
        f'[4/4] Mar {day}: trips={inv.daily_trips} vol={inv.volume_ratio} jac={inv.zone_jaccard} '
        f'inv={inv.passed} rolled_back={rolled_back} fallback_ms={fallback.wall_ms:.1f}ms'
    )
    return RunRecord(
        phase='drift_rollback', day=day, telemetry=fallback, inv_passed=inv.passed,
        daily_trips=inv.daily_trips, volume_ratio=inv.volume_ratio, zone_jaccard=inv.zone_jaccard,
        rolled_back=rolled_back, canary=asdict(canary) if canary is not None else None,
    )
