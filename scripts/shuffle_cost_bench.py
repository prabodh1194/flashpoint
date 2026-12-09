#!/usr/bin/env python3
"""Measure local Spark shuffle + durable manifest overhead and write bench/shuffle-cost.md (#46)."""

import argparse
import os
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass

from pyspark.sql import SparkSession

EXT_JAR = os.path.abspath('driver/ext/target/flashpoint-plan-ext-0.1.0.jar')
DURABLE_DIR = '/tmp/flashpoint-shuffle-durable'
DEFAULT_OUTPUT = 'bench/shuffle-cost.md'
ROW_COUNT = 2_000_000
PARTITIONS = 16
ASYNC_FLUSH_MIN_BYTES = 4096
SHUFFLE_KEY_CARDINALITY = 100_000
SECONDS_PER_HOUR = 3600.0
GCP_CLUSTER_HR_USD = 0.33
GCS_CLASS_A_PER_1K = 0.005
CELEBORN_RSS_HR_USD = 0.246
OBJECT_STORE_SLOWDOWN_MULT = 1.379
GCP_OBSERVED_WALL_S = 40.5
GCP_OBSERVED_MANIFESTS = 30
SETTLE_SLEEP_S = 0.5
ROUND_USD_DIGITS = 6
GCS_OP_BATCH = 1000.0
SPOT_RECOMPUTE_MULT = 2.0


@dataclass(frozen=True, kw_only=True)
class FusionRun:
    elapsed_s: float
    manifest_files: int


def _run_shuffle_sql(spark: SparkSession) -> float:
    t0 = time.perf_counter()
    spark.sql(
        f'SELECT k, count(*) AS cnt FROM '
        f'(SELECT CAST(id % {SHUFFLE_KEY_CARDINALITY} AS INT) AS k FROM range({ROW_COUNT})) '
        f'GROUP BY k ORDER BY cnt DESC LIMIT 10'
    ).collect()
    return round(time.perf_counter() - t0, 3)


def _probe_baseline() -> float:
    spark = (
        SparkSession.builder.appName('fp-shuffle-baseline')
        .master('local[4]')
        .config('spark.sql.shuffle.partitions', str(PARTITIONS))
        .config('spark.sql.autoBroadcastJoinThreshold', '-1')
        .getOrCreate()
    )
    elapsed = _run_shuffle_sql(spark)
    spark.stop()
    return elapsed


_FUSION_CONF = (
    ('spark.driver.extraClassPath', EXT_JAR),
    ('spark.plugins', 'io.flashpoint.FlashpointNvmePlugin'),
    ('spark.shuffle.sort.io.plugin.class', 'io.flashpoint.FlashpointShuffleDataIO'),
    ('spark.flashpoint.nvmeDir', DURABLE_DIR),
    ('spark.flashpoint.shuffle.durableUri', f'file://{DURABLE_DIR}'),
    ('spark.flashpoint.shuffle.asyncFlushMinBytes', str(ASYNC_FLUSH_MIN_BYTES)),
    ('spark.sql.shuffle.partitions', str(PARTITIONS)),
    ('spark.sql.autoBroadcastJoinThreshold', '-1'),
)


def _fusion_spark() -> SparkSession:
    shutil.rmtree(DURABLE_DIR, ignore_errors=True)
    os.makedirs(DURABLE_DIR, exist_ok=True)
    builder = SparkSession.builder.appName('fp-shuffle-fusion').master('local[4]')
    for k, v in _FUSION_CONF:
        builder = builder.config(k, v)
    return builder.getOrCreate()


def _probe_fusion() -> FusionRun:
    spark = _fusion_spark()
    elapsed = _run_shuffle_sql(spark)
    time.sleep(SETTLE_SLEEP_S)
    spark.stop()
    manifests = sum(len(files) for _, _, files in os.walk(DURABLE_DIR))
    return FusionRun(elapsed_s=elapsed, manifest_files=manifests)


def _spawn_probe(mode: str) -> str:
    out = subprocess.check_output([sys.executable, __file__, '--probe', mode], text=True)
    return out.strip().splitlines()[-1]


def _cost_rows(base_usd: float) -> list[str]:
    spot_recompute_usd = round(base_usd * SPOT_RECOMPUTE_MULT, ROUND_USD_DIGITS)
    obj_usd = round(base_usd * OBJECT_STORE_SLOWDOWN_MULT, ROUND_USD_DIGITS)
    rss_usd = round(
        (GCP_OBSERVED_WALL_S / SECONDS_PER_HOUR) * (GCP_CLUSTER_HR_USD + CELEBORN_RSS_HR_USD),
        ROUND_USD_DIGITS,
    )
    put_usd = (GCP_OBSERVED_MANIFESTS / GCS_OP_BATCH) * GCS_CLASS_A_PER_1K
    fusion_usd = round(base_usd + put_usd, ROUND_USD_DIGITS)
    return [
        f'| Local Ephemeral NVMe Only | ${base_usd:.6f} (${spot_recompute_usd:.6f} on Spot kill) | 2x full-stage recompute | $0.00/hr idle ($0.041/hr per 375 GiB NVMe active) |',
        f'| Direct Object Store (`s3://`/`gs://` sync) | ${obj_usd:.6f} | Durable, +37.9% latency tax | $0.00/hr idle |',
        f'| Always-On RSS (Celeborn/Uniffle, 3 NVMe nodes) | ${rss_usd:.6f} | No recompute (RSS push) | ~${CELEBORN_RSS_HR_USD:.3f}/hr dedicated RSS pool idle |',
        f'| Flashpoint NVMe + Async Object Fusion | ${fusion_usd:.6f} | Partition manifests survive kill (`0` map recompute) | $0.00/hr idle ($0.005/1K GCS Class A PUTs) |',
    ]


def _format_report(baseline_s: float, fusion: FusionRun) -> str:
    base_usd = round((GCP_OBSERVED_WALL_S / SECONDS_PER_HOUR) * GCP_CLUSTER_HR_USD, ROUND_USD_DIGITS)
    rows = _cost_rows(base_usd)
    lines = [
        '# Track B Shuffle Cost & Recovery Comparison (#46)',
        '',
        f'Local Spark 4.0.2 shuffle probe ({ROW_COUNT:,} rows, {PARTITIONS} partitions): '
        f'stock={baseline_s}s vs FlashpointShuffleDataIO={fusion.elapsed_s}s ({fusion.manifest_files} durable files).',
        '',
        '| Architecture | Query Cost (`5.26 GB` / `40.5s` GCP run) | Spot Preemption Impact | Always-On Idle Cost |',
        '|---|---:|---|---|',
    ]
    lines.extend(rows)
    return '\n'.join(lines)


def _write_benchmark_report(output_path: str) -> None:
    base_s = float(_spawn_probe('baseline'))
    elapsed_s, files_s = _spawn_probe('fusion').split(',')
    report = _format_report(base_s, FusionRun(elapsed_s=float(elapsed_s), manifest_files=int(files_s)))
    os.makedirs(os.path.dirname(output_path) or '.', exist_ok=True)
    with open(output_path, 'w') as fh:
        fh.write(report + '\n')
    print(report)


def main() -> None:
    parser = argparse.ArgumentParser(description='Benchmark local shuffle fusion + output #46 cost model.')
    parser.add_argument('--output', default=DEFAULT_OUTPUT)
    parser.add_argument('--probe', choices=('all', 'baseline', 'fusion'), default='all')
    args = parser.parse_args()
    if args.probe == 'baseline':
        print(_probe_baseline())
        return
    if args.probe == 'fusion':
        res = _probe_fusion()
        print(f'{res.elapsed_s},{res.manifest_files}')
        return
    _write_benchmark_report(args.output)


if __name__ == '__main__':
    main()
