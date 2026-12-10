"""Shared local Spark session builder, isolated median probes, and SHA-256 parity helpers."""

import hashlib
import os
import statistics
import subprocess
import sys
import time
from collections.abc import Sequence
from dataclasses import dataclass

from pyspark.sql import SparkSession

SHA_HEX_LEN = 12
MS_PER_S = 1000.0
DEFAULT_LOCAL_MASTER = 'local[4]'
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@dataclass(frozen=True, kw_only=True)
class TimedSqlRun:
    elapsed_ms: float
    sha: str


@dataclass(frozen=True, kw_only=True)
class MedianProbeResult:
    median_ms: float
    min_ms: float
    max_ms: float
    sha: str
    plan_text: str


def run_timed_spark_sql(spark: SparkSession, sql: str) -> TimedSqlRun:
    """Execute Spark SQL and return wall-clock ms plus 12-char SHA-256 digest."""
    t0 = time.perf_counter()
    rows = spark.sql(sql).collect()
    elapsed_ms = round((time.perf_counter() - t0) * MS_PER_S, 1)
    return TimedSqlRun(elapsed_ms=elapsed_ms, sha=digest_rows(rows))


def _register_parquet_views(spark: SparkSession, views: dict[str, str]) -> None:
    for view_name, path in views.items():
        spark.read.parquet(path).createOrReplaceTempView(view_name)


def run_parquet_views_sql(
    app_name: str,
    partitions: int,
    views: dict[str, str],
    sql: str,
    conf: dict[str, str] | None = None,
    *,
    warmup: bool = False,
) -> TimedSqlRun:
    """Boot local Spark, register Parquet views, optionally warm JIT, and time SQL."""
    spark = build_local_spark(app_name, partitions, conf)
    _register_parquet_views(spark, views)
    if warmup:
        run_timed_spark_sql(spark, sql)
    measured = run_timed_spark_sql(spark, sql)
    spark.stop()
    return measured


def run_median_probe(
    app_name: str,
    partitions: int,
    views: dict[str, str],
    sql: str,
    conf: dict[str, str],
    *,
    iters: int,
) -> MedianProbeResult:
    """Boot local Spark, warm JIT, collect EXPLAIN + N-run median latency and SHA."""
    spark = build_local_spark(app_name, partitions, conf)
    _register_parquet_views(spark, views)
    run_timed_spark_sql(spark, sql)
    plan_rows = spark.sql(f'EXPLAIN FORMATTED {sql}').collect()
    plan_text = '\n'.join(str(r[0]) for r in plan_rows)
    runs = [run_timed_spark_sql(spark, sql) for _ in range(iters)]
    spark.stop()
    times = [r.elapsed_ms for r in runs]
    return MedianProbeResult(
        median_ms=round(statistics.median(times), 1),
        min_ms=min(times), max_ms=max(times), sha=runs[0].sha, plan_text=plan_text,
    )


def spawn_probe_cmd(script_path: str, probe_name: str) -> str:
    """Run a benchmark script's --probe mode in an isolated JVM subprocess."""
    cmd = [sys.executable, script_path, '--probe', probe_name]
    return subprocess.check_output(cmd, text=True, stderr=subprocess.STDOUT)


def write_bench_report(filename: str, lines: list[str]) -> str:
    """Write a markdown benchmark report under bench/ and print it."""
    path = os.path.join(REPO_ROOT, 'bench', filename)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    text = '\n'.join(lines)
    with open(path, 'w') as fh:
        fh.write(text + '\n')
    print(text)
    return path


def build_local_spark(
    app_name: str,
    partitions: int,
    extra_conf: dict[str, str] | None = None,
    *,
    master: str = DEFAULT_LOCAL_MASTER,
) -> SparkSession:
    """Create a SparkSession with deterministic shuffle partitions."""
    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config('spark.sql.shuffle.partitions', str(partitions))
    )
    if extra_conf is not None:
        for key, val in extra_conf.items():
            builder = builder.config(key, val)
    return builder.getOrCreate()


def _fmt_cell(cell: object) -> str:
    if isinstance(cell, float):
        return f'{cell:.2f}'
    return str(cell)


def _fmt_row(row: Sequence[object]) -> str:
    return '|'.join(_fmt_cell(cell) for cell in row)


def digest_rows(rows: Sequence[Sequence[object]]) -> str:
    """Return a 12-char SHA-256 digest over canonicalized query result rows."""
    lines = [_fmt_row(row) for row in rows]
    return hashlib.sha256('\n'.join(lines).encode()).hexdigest()[:SHA_HEX_LEN]
