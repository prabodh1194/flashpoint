#!/usr/bin/env python3
"""Measure Flashpoint cold-start tier ladder timings and write bench/coldstart.md (#6)."""

import argparse
import os
import time
from dataclasses import dataclass

from gcp_coldstart_ops import GceBenchTimings, run_gcp_coldstart_ladder
from pyspark.sql import SparkSession

DEFAULT_SQL = 'SELECT count(*) FROM range(100000)'
LOCAL_GRPC_PORT = 15002
DEFAULT_OUTPUT = 'bench/coldstart.md'
GCE_SPOT_IDLE_USD_HR = 0.042
GCE_ONDEMAND_USD_HR = 0.169


@dataclass(frozen=True, kw_only=True)
class LocalColdstartResult:
    connect_s: float
    warm_s: float


def _measure_connect(remote_url: str) -> LocalColdstartResult:
    t0 = time.perf_counter()
    spark = SparkSession.builder.remote(remote_url).getOrCreate()
    spark.sql(DEFAULT_SQL).collect()
    first_s = time.perf_counter() - t0
    t1 = time.perf_counter()
    spark.sql(DEFAULT_SQL).collect()
    warm_s = time.perf_counter() - t1
    spark.stop()
    return LocalColdstartResult(connect_s=round(first_s, 3), warm_s=round(warm_s, 3))


def _probe_warm_seconds(remote_url: str) -> float:
    return _measure_connect(remote_url).warm_s


def _format_gcp_report(t: GceBenchTimings) -> str:
    return '\n'.join(
        [
            '# Cold-Start Tier Ladder (`n2d-standard-4`, `us-central1-a`)',
            '',
            '| Tier | Cloud Config | Measured Start + 1st SQL (s) | Idle $/hr | Notes |',
            '|---|---|---:|---:|---|',
            f'| Tier C | Cold Debian 12 + runtime Spark install | {t.tier_c_s} | $0.00 | Zero pre-warmed infra |',
            f'| Tier B | Baked GCE Golden Image + Java AppCDS `.jsa` | {t.tier_b_s} | $0.00 | No apt/curl/Ivy pull at boot |',
            f'| Tier A | Warm running GCE Spot / On-demand VM | {t.tier_a_s} | ${GCE_SPOT_IDLE_USD_HR:.3f}–${GCE_ONDEMAND_USD_HR:.3f} | Always-warm session |',
            '',
            '- AWS Fargate (SOCI v2 + AppCDS `.jsa` baked in `driver/Dockerfile`) awaits live AWS run (`aws sts` unconfigured locally).',
        ]
    )


def _write_report(path: str, content: str) -> None:
    os.makedirs(os.path.dirname(path) or '.', exist_ok=True)
    with open(path, 'w') as fh:
        fh.write(content + '\n')


def main() -> None:
    parser = argparse.ArgumentParser(description='Measure cold-start ladder tiers (Local / GCP).')
    parser.add_argument('--cloud', choices=('local', 'gcp-live'), default='local')
    parser.add_argument('--remote', default=f'sc://127.0.0.1:{LOCAL_GRPC_PORT}')
    parser.add_argument('--output', default=DEFAULT_OUTPUT)
    args = parser.parse_args()
    if args.cloud == 'gcp-live':
        report = _format_gcp_report(run_gcp_coldstart_ladder(_probe_warm_seconds))
        _write_report(args.output, report)
        print(report)
        return
    res = _measure_connect(args.remote)
    print(f'| Tier | Measured (s) | Endpoint |\n|---|---:|---|\n| Connect + 1st SQL | {res.connect_s} | `{args.remote}` |\n| Warm Session SQL | {res.warm_s} | reused session |')


if __name__ == '__main__':
    main()
