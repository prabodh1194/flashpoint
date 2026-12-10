"""Execute stock Spark vs Flashpoint engine rules on REAL Hugging Face Ethereum Parquet (#81)."""

import os
import sys
from dataclasses import dataclass

from local_spark import REPO_ROOT, build_local_spark, run_parquet_views_sql, run_timed_spark_sql
from pyspark.sql import SparkSession
from torture_suite.datasets import ETH_ADDRS_PQ, ETH_SPARK_PQ, ETH_WINDOWS_PQ

GATEWAY_DIR = os.path.join(REPO_ROOT, 'gateway')
if GATEWAY_DIR not in sys.path:
    sys.path.insert(0, GATEWAY_DIR)

from planner.ast_rewriter import rewrite_sql_splitjoin  # noqa: E402

EXT_JAR = os.path.join(REPO_ROOT, 'driver', 'ext', 'target', 'flashpoint-plan-ext-0.1.0.jar')
SPARK_PARTITIONS = 16
ETH_HOT_THRESHOLD = 5_000

ETH_SKEW_SQL = (
    'SELECT a.addr, COUNT(*) AS tx_cnt, ROUND(SUM(t.value), 2) AS total_val '
    'FROM eth_tx t JOIN eth_addrs a ON t.to_address = a.addr '
    'GROUP BY a.addr ORDER BY tx_cnt DESC, a.addr ASC LIMIT 10'
)

ETH_RANGE_SQL = (
    'SELECT w.blk_start, COUNT(*) AS tx_cnt, ROUND(AVG(t.gas_price - w.avg_epoch_gas), 2) AS gas_delta '
    'FROM eth_tx t JOIN eth_block_windows w '
    'ON t.block_number BETWEEN w.blk_start AND w.blk_end '
    'GROUP BY w.blk_start ORDER BY w.blk_start ASC LIMIT 15'
)

EXT_CONF = {
    'spark.driver.extraClassPath': EXT_JAR,
    'spark.sql.extensions': 'io.flashpoint.FlashpointPlanExtensions',
    'spark.flashpoint.rangeEquiJoin': 'true',
    'spark.flashpoint.directBroadcastJoin': 'true',
    'spark.flashpoint.aqoraHashMb': '128',
    'spark.sql.autoBroadcastJoinThreshold': '-1',
}


@dataclass(frozen=True, kw_only=True)
class TortureResult:
    name: str
    pattern: str
    stock_ms: float
    opt_ms: float
    speedup_x: float
    parity_sha: str


def _register_eth_views(spark: SparkSession) -> None:
    spark.read.parquet(ETH_SPARK_PQ).createOrReplaceTempView('eth_tx')
    spark.read.parquet(ETH_ADDRS_PQ).createOrReplaceTempView('eth_addrs')
    spark.read.parquet(ETH_WINDOWS_PQ).createOrReplaceTempView('eth_block_windows')


def _bench_skew_ast_rewrite(spark: SparkSession) -> TortureResult:
    stock = run_timed_spark_sql(spark, ETH_SKEW_SQL)
    rewritten = rewrite_sql_splitjoin(ETH_SKEW_SQL, threshold=ETH_HOT_THRESHOLD)
    opt = run_timed_spark_sql(spark, rewritten.sql)
    if stock.sha != opt.sha:
        raise RuntimeError(f'ETH skew parity mismatch: stock={stock.sha} opt={opt.sha}')
    return TortureResult(
        name='HF ETH Mainnet Skew (787K real txs, 11,079:1)',
        pattern='gateway.ast_rewriter SplitJoin',
        stock_ms=stock.elapsed_ms, opt_ms=opt.elapsed_ms,
        speedup_x=round(stock.elapsed_ms / opt.elapsed_ms, 2), parity_sha=opt.sha,
    )


def _bench_range_scala_ext(stock_ms: float, stock_sha: str) -> TortureResult:
    views = {'eth_tx': ETH_SPARK_PQ, 'eth_block_windows': ETH_WINDOWS_PQ}
    opt = run_parquet_views_sql('fp-torture-ext', SPARK_PARTITIONS, views, ETH_RANGE_SQL, EXT_CONF)
    if stock_sha != opt.sha:
        raise RuntimeError(f'ETH range parity mismatch: stock={stock_sha} opt={opt.sha}')
    return TortureResult(
        name='HF ETH Block-Window Range (787K x epochs)',
        pattern='Scala RangeBucketOptimizerRule',
        stock_ms=stock_ms, opt_ms=opt.elapsed_ms,
        speedup_x=round(stock_ms / opt.elapsed_ms, 2), parity_sha=opt.sha,
    )


def run_torture_suite() -> list[TortureResult]:
    """Execute real Hugging Face Ethereum torture cases with exact SHA-256 parity."""
    # Boot the JVM with EXT_JAR on classpath from the first SparkSession; toggle rules per run.
    base_conf = {'spark.driver.extraClassPath': EXT_JAR, 'spark.sql.autoBroadcastJoinThreshold': '-1'}
    stock_spark = build_local_spark('fp-torture-stock', SPARK_PARTITIONS, base_conf)
    _register_eth_views(stock_spark)
    skew_res = _bench_skew_ast_rewrite(stock_spark)
    range_stock = run_timed_spark_sql(stock_spark, ETH_RANGE_SQL)
    stock_spark.stop()
    range_res = _bench_range_scala_ext(range_stock.elapsed_ms, range_stock.sha)
    return [skew_res, range_res]
