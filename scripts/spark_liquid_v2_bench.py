#!/usr/bin/env python3
"""End-to-end Spark 4.0.2 SQL benchmark: Stock Parquet vs streaming Rust Parquet V2 & filter-agnostic LiquidCache JNI."""

import os
import shutil

from local_spark import REPO_ROOT, TimedSqlRun, build_local_spark, run_timed_spark_sql
from pyspark.sql import SparkSession

EXT_JAR = os.path.join(REPO_ROOT, 'driver', 'ext', 'target', 'flashpoint-plan-ext-0.1.0.jar')
NATIVE_LIB = os.path.join(REPO_ROOT, 'driver', 'native-engine', 'build', 'release', 'libflashpoint_native.dylib')
ETH_V2 = '/tmp/flashpoint-native-bench/eth_tx_sorted_v2.parquet'
ETH_ADDRS = '/tmp/flashpoint-hf/eth_addrs.parquet'
LIQUID_CACHE = '/tmp/flashpoint-native-bench/spark-liquid-cache'
SPARK_PARTITIONS = 4
WARMUP_BLK_LO = 5_541_500
WARMUP_BLK_HI = 5_541_650
UNSEEN_BLK_LO = 5_542_000
UNSEEN_BLK_HI = 5_542_150

RANGE_SQL = (
    'SELECT to_address, COUNT(*) AS cnt, SUM(gas) AS total_gas '
    'FROM {tbl} WHERE block_number BETWEEN {lo} AND {hi} '
    'GROUP BY to_address ORDER BY cnt DESC, to_address ASC LIMIT 10'
)
JOIN_SQL = (
    'SELECT (d.first_blk % 64) AS bkt, COUNT(*) AS cnt, SUM(t.gas + d.seen_cnt) AS total '
    'FROM {tx} t JOIN {addr} d ON t.to_address = d.addr GROUP BY 1 ORDER BY 1'
)
EDGE_SQL = (
    'SELECT COUNT(*) AS cnt, SUM(gas) AS total_gas '
    'FROM {tbl} WHERE receipt_status = 1 AND block_number < 9223372036854775807'
)


def _load_views(spark: SparkSession) -> None:
    spark.read.parquet(ETH_V2).createOrReplaceTempView('stock_tx')
    spark.read.parquet(ETH_ADDRS).createOrReplaceTempView('stock_addrs')
    pq_opts = {'nativeLibPath': NATIVE_LIB, 'liquidCacheDir': ''}
    liq_opts = {'nativeLibPath': NATIVE_LIB, 'liquidCacheDir': LIQUID_CACHE}
    spark.read.format('flashpoint-liquid').options(**pq_opts).load(ETH_V2).createOrReplaceTempView('fp_pq_tx')
    spark.read.format('flashpoint-liquid').options(**liq_opts).load(ETH_V2).createOrReplaceTempView('fp_liq_tx')
    spark.read.format('flashpoint-liquid').options(**liq_opts).load(ETH_ADDRS).createOrReplaceTempView('fp_liq_addrs')


def _verify_runs(label: str, stock: TimedSqlRun, fp_pq: TimedSqlRun, fp_liq: TimedSqlRun) -> None:
    if stock.sha != fp_pq.sha or stock.sha != fp_liq.sha:
        raise RuntimeError(f'{label} SHA mismatch: stock={stock.sha} pq={fp_pq.sha} liq={fp_liq.sha}')
    print(
        f'SPARK_V2_{label} stock_ms={stock.elapsed_ms} fp_pq_stream_ms={fp_pq.elapsed_ms} '
        f'fp_liquid_unseen_ms={fp_liq.elapsed_ms} pq_x={stock.elapsed_ms / fp_pq.elapsed_ms:.2f} '
        f'liq_x={stock.elapsed_ms / fp_liq.elapsed_ms:.2f} sha={fp_liq.sha}'
    )


def _warmup_views(spark: SparkSession) -> set[str]:
    _load_views(spark)
    for tbl in ('stock_tx', 'fp_pq_tx', 'fp_liq_tx'):
        run_timed_spark_sql(spark, RANGE_SQL.format(tbl=tbl, lo=WARMUP_BLK_LO, hi=WARMUP_BLK_HI))
    return set(os.listdir(LIQUID_CACHE))


def _run_benchmark_suite(spark: SparkSession) -> None:
    before = _warmup_views(spark)
    q1 = [run_timed_spark_sql(spark, RANGE_SQL.format(tbl=t, lo=UNSEEN_BLK_LO, hi=UNSEEN_BLK_HI)) for t in ('stock_tx', 'fp_pq_tx', 'fp_liq_tx')]
    if set(os.listdir(LIQUID_CACHE)) != before:
        raise RuntimeError('Filter-agnostic cache violated: new cache files created on unseen range!')
    _verify_runs('Q1_UNSEEN_RANGE', *q1)
    edge = [run_timed_spark_sql(spark, EDGE_SQL.format(tbl=t)) for t in ('stock_tx', 'fp_pq_tx', 'fp_liq_tx')]
    _verify_runs('EDGE_INT32_MAX', *edge)
    q2 = [run_timed_spark_sql(spark, JOIN_SQL.format(tx=tx, addr=ad)) for tx, ad in (('stock_tx', 'stock_addrs'), ('fp_liq_tx', 'fp_liq_addrs'), ('fp_liq_tx', 'fp_liq_addrs'))]
    _verify_runs('Q2_JOIN', *q2)


def _run_guarded(spark: SparkSession) -> None:
    try:
        _run_benchmark_suite(spark)
    finally:
        spark.stop()


def main() -> None:
    if os.path.exists(LIQUID_CACHE):
        shutil.rmtree(LIQUID_CACHE)
    os.makedirs(LIQUID_CACHE, exist_ok=True)
    conf = {'spark.driver.extraClassPath': EXT_JAR, 'spark.sql.autoBroadcastJoinThreshold': '-1'}
    _run_guarded(build_local_spark('fp-liquid-v2-bench', SPARK_PARTITIONS, conf))


if __name__ == '__main__':
    main()
