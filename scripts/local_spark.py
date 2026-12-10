"""Shared local Spark session builder and SHA-256 parity helper for $0 local benchmarks."""

import hashlib
from collections.abc import Sequence

from pyspark.sql import SparkSession

SHA_HEX_LEN = 12
DEFAULT_LOCAL_MASTER = 'local[4]'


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
