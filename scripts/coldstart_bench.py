#!/usr/bin/env python3
"""Measure Flashpoint cold-start tier ladder timings for Local or GCP GCE (#6)."""

import argparse
import json
import subprocess
import time
from dataclasses import dataclass

from pyspark.sql import SparkSession

DEFAULT_SQL = 'SELECT count(*) FROM range(100000)'
LOCAL_GRPC_PORT = 15002


@dataclass(frozen=True, kw_only=True)
class LocalColdstartResult:
    connect_s: float
    warm_s: float


def _measure_local(remote_url: str) -> LocalColdstartResult:
    t0 = time.perf_counter()
    spark = SparkSession.builder.remote(remote_url).getOrCreate()
    spark.sql(DEFAULT_SQL).collect()
    first_s = time.perf_counter() - t0
    t1 = time.perf_counter()
    spark.sql(DEFAULT_SQL).collect()
    warm_s = time.perf_counter() - t1
    return LocalColdstartResult(connect_s=round(first_s, 3), warm_s=round(warm_s, 3))


def _fetch_gcp_boot_json(instance: str, zone: str) -> dict:
    raw = subprocess.check_output(
        [
            'gcloud',
            'compute',
            'ssh',
            instance,
            f'--zone={zone}',
            '--command=cat /var/log/flashpoint-coldstart.json',
        ],
        text=True,
    )
    return json.loads(raw.strip())


def main() -> None:
    parser = argparse.ArgumentParser(description='Measure cold-start ladder tiers (Local / GCP).')
    parser.add_argument('--cloud', choices=('local', 'gcp'), default='local')
    parser.add_argument('--remote', default=f'sc://127.0.0.1:{LOCAL_GRPC_PORT}')
    parser.add_argument('--gcp-instance', default='flashpoint-dev-spark-driver')
    parser.add_argument('--gcp-zone', default='us-central1-a')
    args = parser.parse_args()
    if args.cloud == 'gcp':
        stats = _fetch_gcp_boot_json(args.gcp_instance, args.gcp_zone)
        print(json.dumps({'cloud': 'gcp', **stats}, indent=2))
        return
    res = _measure_local(args.remote)
    print(f'| Tier | Measured (s) | Endpoint |\n|---|---:|---|\n| Connect + 1st SQL | {res.connect_s} | `{args.remote}` |\n| Warm Session SQL | {res.warm_s} | reused session |')


if __name__ == '__main__':
    main()
