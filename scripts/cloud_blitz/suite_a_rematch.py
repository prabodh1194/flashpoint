"""Suite A (#75/#76): 16-vCPU GCP Spot B1/B3/B4 rematch against GCS + live Snowflake DIIT."""

from __future__ import annotations

import os
import sys
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DecimalType

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from local_spark import build_local_spark, run_timed_spark_sql

DEFAULT_BUCKET = 'flashpoint-dev-query-results-gen-lang-client-0006564151'
DEFAULT_MASTER = 'spark://10.10.0.2:7077'
DEFAULT_NATIVE_SO = '/opt/spark/jars/libflashpoint_native.so'
DEFAULT_PARTITIONS = 48
OP_MARKERS = ('RangePrefixAgg', 'CometHashAggregate', 'CometColumnarExchange', 'CometNativeShuffle', 'DirectAgg(')

SQL_B1 = (
    "SELECT DATE_FORMAT(w.center_ts, 'yyyy-MM-dd HH:mm:ss') AS win_ts, COUNT(*) AS tx_cnt, "
    'CAST(ROUND(AVG(t.gas), 2) AS DECIMAL(18,2)) AS avg_gas, SUM(t.gas) AS sum_gas '
    'FROM {tbl} t JOIN eth_ts_windows w '
    'ON t.block_ts >= w.center_ts - INTERVAL 30 MINUTES AND t.block_ts < w.center_ts + INTERVAL 30 MINUTES '
    'WHERE t.gas > 21000 GROUP BY w.center_ts ORDER BY win_ts LIMIT 50'
)

SQL_B4 = (
    "SELECT DATE_FORMAT(DATE_TRUNC('HOUR', w.center_ts), 'yyyy-MM-dd HH:mm:ss') AS hr_ts, "
    'COUNT(*) AS matched_pairs, CAST(ROUND(AVG(t.gas), 2) AS DECIMAL(18,2)) AS avg_gas, SUM(t.gas) AS sum_gas '
    'FROM {tbl} t JOIN eth_min_windows w '
    'ON t.block_ts >= w.center_ts - INTERVAL 5 MINUTES AND t.block_ts < w.center_ts + INTERVAL 5 MINUTES '
    "WHERE t.gas > 21000 GROUP BY DATE_TRUNC('HOUR', w.center_ts) ORDER BY hr_ts LIMIT 50"
)

SQL_B3 = (
    'SELECT u.displayname, COUNT(*) AS answer_cnt, SUM(a.score) AS total_score, '
    'CAST(ROUND(AVG(q.viewcount), 2) AS DECIMAL(18,2)) AS avg_q_views '
    'FROM so_answers a JOIN so_questions q ON a.parentid = q.id '
    'JOIN so_users u ON a.owneruserid = u.id '
    'WHERE q.score >= 1 AND a.score >= 1 GROUP BY u.displayname '
    'ORDER BY answer_cnt DESC, u.displayname ASC LIMIT 25'
)


@dataclass(frozen=True, kw_only=True)
class CloudQueryReceipt:
    """Measured latency, SHA-256 prefix, and active native operators for a cloud query."""

    label: str
    ms: float
    sha: str
    ops: list[str]


def cloud_spark_conf(native_so: str, extra: dict[str, str]) -> dict[str, str]:
    """Return 16-vCPU GCP Spot Spark + Comet 1.2.0 + Flashpoint native configuration."""
    jopts = f'-Djava.library.path=/opt/spark/jars -Dflashpoint.native.lib={native_so}'
    conf = {
        'spark.driver.host': '10.10.0.2', 'spark.driver.memory': '8g', 'spark.executor.memory': '8g',
        'spark.memory.offHeap.enabled': 'true', 'spark.memory.offHeap.size': '3g', 'spark.executor.cores': '4',
        'spark.driver.extraJavaOptions': jopts, 'spark.executor.extraJavaOptions': jopts,
        'spark.plugins': 'org.apache.spark.CometPlugin,io.flashpoint.FlashpointNvmePlugin',
        'spark.sql.extensions': 'io.flashpoint.FlashpointPlanExtensions',
        'spark.shuffle.manager': 'org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager',
        'spark.comet.enabled': 'true', 'spark.comet.exec.enabled': 'true', 'spark.comet.scan.enabled': 'true',
        'spark.flashpoint.rangePrefixAgg': 'true', 'spark.flashpoint.nvmeCache.enabled': 'true',
        'spark.hadoop.fs.gs.impl': 'io.flashpoint.FlashpointCachedGcsFS',
    }
    return {**conf, **extra}


def open_cloud_spark(
    app_name: str,
    partitions: int,
    native_so: str,
    master: str,
    extra: dict[str, str],
) -> SparkSession:
    """Set native library env var and open a configured 16-vCPU GCP SparkSession."""
    os.environ['FLASHPOINT_NATIVE_LIB'] = native_so
    spark = build_local_spark(app_name, partitions, cloud_spark_conf(native_so, extra), master=master)
    spark.sparkContext.setLogLevel('WARN')
    return spark


def register_normalized_view(spark: SparkSession, path: str, view_name: str) -> None:
    """Cast scale-0 Snowflake Decimal(38,0) Parquet exports to BIGINT and lowercase columns."""
    df = spark.read.parquet(path)
    cols = [
        F.col(f.name).cast('bigint').alias(f.name.lower())
        if isinstance(f.dataType, DecimalType) and f.dataType.scale == 0
        else F.col(f.name).alias(f.name.lower())
        for f in df.schema.fields
    ]
    df.select(*cols).createOrReplaceTempView(view_name)


def time_cloud_query(spark: SparkSession, label: str, sql: str) -> CloudQueryReceipt:
    """Capture EXPLAIN native operators and wall-clock execution time via local_spark."""
    plan = spark.sql(f'EXPLAIN FORMATTED {sql}').collect()[0][0]
    ops = [tok for tok in OP_MARKERS if tok in plan]
    timed = run_timed_spark_sql(spark, sql)
    return CloudQueryReceipt(label=label, ms=timed.elapsed_ms, sha=timed.sha, ops=ops)


def register_suite_a_views(spark: SparkSession, bucket: str, diit_glob: str) -> None:
    """Register all Suite A GCS Parquet and live Snowflake DIIT temporary views."""
    base = f'gs://{bucket}/bench-cloud'
    sources = [
        (f'{base}/eth_tx', 'eth_tx'), (f'{base}/eth_ts_windows', 'eth_ts_windows'),
        (f'{base}/eth_min_windows', 'eth_min_windows'), (f'{base}/so_answers', 'so_answers'),
        (f'{base}/so_questions', 'so_questions'), (f'{base}/so_users', 'so_users'), (diit_glob, 'eth_tx_diit'),
    ]
    list(map(lambda pair: register_normalized_view(spark, pair[0], pair[1]), sources))


def execute_suite_a(spark: SparkSession, bucket: str, diit_glob: str) -> dict:
    """Execute cold/warm B1, B3, B4 runs over Suite A GCS + live DIIT views."""
    register_suite_a_views(spark, bucket, diit_glob)
    queries = [('b1_diit', SQL_B1.format(tbl='eth_tx_diit')), ('b3_so_3way', SQL_B3), ('b4_diit', SQL_B4.format(tbl='eth_tx_diit'))]
    return {f'{tag}_{p}': time_cloud_query(spark, f'{tag}_{p}', sql).__dict__ for tag, sql in queries for p in ('cold', 'warm')}
