#!/usr/bin/env python3
"""End-to-end Spark 4.0.2 SQL benchmark: Stock Parquet vs Flashpoint Native Rust V2/LiquidCache JNI."""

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
TEST_BLK_LO = 5_542_000
TEST_BLK_HI = 5_542_150

RANGE_SQL = (
    'SELECT to_address, COUNT(*) AS cnt, SUM(gas) AS total_gas '
    'FROM {tbl} WHERE block_number BETWEEN {lo} AND {hi} '
    'GROUP BY to_address ORDER BY cnt DESC, to_address ASC LIMIT 10'
)
JOIN_SQL = (
    'SELECT (d.first_blk % 64) AS bkt, COUNT(*) AS cnt, SUM(t.gas + d.seen_cnt) AS total '
    'FROM {tx} t JOIN {addr} d ON t.to_address = d.addr GROUP BY 1 ORDER BY 1'
)


def _load_views(spark: SparkSession) -> None:
    spark.read.parquet(ETH_V2).createOrReplaceTempView('stock_tx')
    spark.read.parquet(ETH_ADDRS).createOrReplaceTempView('stock_addrs')
    opts = {'nativeLibPath': NATIVE_LIB, 'liquidCacheDir': LIQUID_CACHE}
    spark.read.format('flashpoint-liquid').options(**opts).load(ETH_V2).createOrReplaceTempView('fp_tx')
    spark.read.format('flashpoint-liquid').options(**opts).load(ETH_ADDRS).createOrReplaceTempView('fp_addrs')


def _verify_pair(label: str, stock: TimedSqlRun, fp_cold: TimedSqlRun, fp_warm: TimedSqlRun) -> None:
    if stock.sha != fp_cold.sha or stock.sha != fp_warm.sha:
        raise RuntimeError(f'{label} SHA mismatch: stock={stock.sha} cold={fp_cold.sha} warm={fp_warm.sha}')
    print(
        f'SPARK_V2_{label} stock_ms={stock.elapsed_ms} fp_cold_ms={fp_cold.elapsed_ms} '
        f'fp_warm_ms={fp_warm.elapsed_ms} cold_x={stock.elapsed_ms / fp_cold.elapsed_ms:.2f} '
        f'warm_x={stock.elapsed_ms / fp_warm.elapsed_ms:.2f} sha={fp_warm.sha}'
    )


def _run_benchmark_suite(spark: SparkSession) -> None:
    _load_views(spark)
    run_timed_spark_sql(spark, RANGE_SQL.format(tbl='stock_tx', lo=WARMUP_BLK_LO, hi=WARMUP_BLK_HI))
    run_timed_spark_sql(spark, RANGE_SQL.format(tbl='fp_tx', lo=WARMUP_BLK_LO, hi=WARMUP_BLK_HI))
    q1_s = run_timed_spark_sql(spark, RANGE_SQL.format(tbl='stock_tx', lo=TEST_BLK_LO, hi=TEST_BLK_HI))
    q1_c = run_timed_spark_sql(spark, RANGE_SQL.format(tbl='fp_tx', lo=TEST_BLK_LO, hi=TEST_BLK_HI))
    q1_w = run_timed_spark_sql(spark, RANGE_SQL.format(tbl='fp_tx', lo=TEST_BLK_LO, hi=TEST_BLK_HI))
    _verify_pair('Q1_RANGE', q1_s, q1_c, q1_w)
    q2_s = run_timed_spark_sql(spark, JOIN_SQL.format(tx='stock_tx', addr='stock_addrs'))
    q2_c = run_timed_spark_sql(spark, JOIN_SQL.format(tx='fp_tx', addr='fp_addrs'))
    q2_w = run_timed_spark_sql(spark, JOIN_SQL.format(tx='fp_tx', addr='fp_addrs'))
    _verify_pair('Q2_JOIN', q2_s, q2_c, q2_w)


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
