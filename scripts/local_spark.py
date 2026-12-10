"""Shared local Spark session builder and SHA-256 parity helper for $0 local benchmarks."""

import hashlib
import os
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


def run_timed_spark_sql(spark: SparkSession, sql: str) -> TimedSqlRun:
    """Execute Spark SQL and return wall-clock ms plus 12-char SHA-256 digest."""
    t0 = time.perf_counter()
    rows = spark.sql(sql).collect()
    elapsed_ms = round((time.perf_counter() - t0) * MS_PER_S, 1)
    return TimedSqlRun(elapsed_ms=elapsed_ms, sha=digest_rows(rows))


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
    app_name: str, partitions: int, extra_conf: dict[str, str] | None = None
) -> SparkSession:
    """Create a local SparkSession with deterministic shuffle partitions."""
    builder = (
        SparkSession.builder.appName(app_name)
        .master(DEFAULT_LOCAL_MASTER)
        .config('spark.sql.shuffle.partitions', str(partitions))
    )
    if extra_conf is not None:
        for key, val in extra_conf.items():
            builder = builder.config(key, val)
    return builder.getOrCreate()


def _fmt_row(row: Sequence[object]) -> str:
    return '|'.join(_fmt_cell(cell) for cell in row)


def digest_rows(rows: Sequence[Sequence[object]]) -> str:
    """Return a 12-char SHA-256 digest over canonicalized query result rows."""
    lines = [_fmt_row(row) for row in rows]
    return hashlib.sha256('\n'.join(lines).encode()).hexdigest()[:SHA_HEX_LEN]


def _fmt_cell(cell: object) -> str:
    if isinstance(cell, float):
        return f'{cell:.2f}'
    return str(cell)
