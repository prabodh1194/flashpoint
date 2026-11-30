"""End-to-end Track A adaptive query planner prototype on real HF NYC Taxi data."""

import json
import os
import signal
import subprocess
import sys
from dataclasses import asdict
from typing import Any

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from track_a.config import DRIFT_CHECK_DAYS, TELEMETRY_PATH, YELLOW_FEB_RAW
from track_a.dataset import collect_dataset_profile, ensure_hf_dataset
from track_a.models import PrototypeReport
from track_a.phases import (
    drift_single_day,
    run_benchmarks,
    run_synthesis_phase,
    run_training_phase,
)
from track_a.spark_env import connect_session, start_local_spark
from track_a.telemetry import resolve_app_id


def _register_views(spark: Any) -> None:
    paths = ensure_hf_dataset(spark)
    spark.read.parquet(paths.fhvhv_part_path).createOrReplaceTempView('mar_fhvhv')
    spark.read.parquet(paths.feb_ref_path).createOrReplaceTempView('feb_ref')
    spark.read.parquet(paths.yellow_mar_path).createOrReplaceTempView('yellow_mar')
    spark.read.parquet(YELLOW_FEB_RAW).createOrReplaceTempView('feb_yellow')


def _execute_pipeline(spark: Any, app_id: str) -> PrototypeReport:
    _register_views(spark)
    ds_profile = collect_dataset_profile(spark)
    train_runs = run_training_phase(spark, app_id)
    train_avg = sum(r.telemetry.wall_ms for r in train_runs) / len(train_runs)
    registry = run_synthesis_phase(spark, app_id, train_avg, ds_profile.pre_avg_daily_trips)
    bench_runs = run_benchmarks(spark, app_id, registry)
    besp_times = [r.telemetry.wall_ms for r in bench_runs if r.phase == 'bench_bespoke']
    besp_avg = sum(besp_times) / len(besp_times)
    drift_runs = [drift_single_day(spark, app_id, day, besp_avg, registry) for day in DRIFT_CHECK_DAYS]
    return PrototypeReport(dataset=ds_profile, registry=registry, runs=train_runs + bench_runs + drift_runs)


def _stop_children(children: list[subprocess.Popen]) -> None:
    for proc in children:
        if proc.poll() is None:
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)


def _write_report(report: PrototypeReport) -> None:
    with open(TELEMETRY_PATH, 'w') as fh:
        json.dump(asdict(report), fh, indent=2)
    print(f'[done] dataset={asdict(report.dataset)} telemetry={TELEMETRY_PATH}')


def _run_session(children: list[subprocess.Popen]) -> None:
    try:
        report = _execute_pipeline(connect_session(), resolve_app_id())
        _write_report(report)
    finally:
        _stop_children(children)


def main() -> None:
    """Run the real Hugging Face NYC Taxi adaptive planner prototype end-to-end."""
    children: list[subprocess.Popen] = []
    start_local_spark(children)
    _run_session(children)


if __name__ == '__main__':
    main()
