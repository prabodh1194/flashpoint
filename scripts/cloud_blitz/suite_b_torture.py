"""Suite B (#81) & Suite C (#77): Multi-GB 16-vCPU torture & CometNativeShuffle SIGKILL runner."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from cloud_guard import require_cloud_spend
from suite_a_rematch import (
    DEFAULT_BUCKET,
    DEFAULT_MASTER,
    DEFAULT_NATIVE_SO,
    DEFAULT_PARTITIONS,
    execute_suite_a,
    open_cloud_spark,
    register_normalized_view,
    time_cloud_query,
)
from suite_r2_mega import AQORA_EXTRA_CONF, R2_QUERIES, register_r2_views

SIGKILL_PARTITIONS = 96

SQL_ETH30M_RANGE = (
    "SELECT /*+ BROADCAST(w) */ DATE_FORMAT(DATE_TRUNC('HOUR', w.center_ts), 'yyyy-MM-dd HH:mm:ss') AS hr_ts, "
    'COUNT(*) AS matched_pairs, CAST(ROUND(AVG(t.gas), 2) AS DECIMAL(18,2)) AS avg_gas, SUM(t.gas) AS sum_gas '
    'FROM eth30m t JOIN eth30m_wins w '
    'ON t.block_ts >= w.center_ts - INTERVAL 5 MINUTES AND t.block_ts < w.center_ts + INTERVAL 5 MINUTES '
    "WHERE t.gas > 21000 GROUP BY DATE_TRUNC('HOUR', w.center_ts) ORDER BY hr_ts LIMIT 50"
)

SQL_ETH30M_SKEW = (
    'SELECT t.to_address, COUNT(*) AS tx_cnt, SUM(t.gas) AS total_gas, MAX(d.seen_cnt) AS total_seen '
    'FROM eth30m t JOIN eth30m_addrs d ON t.to_address = d.addr '
    'WHERE t.to_address IS NOT NULL AND d.seen_cnt >= 1000 '
    'GROUP BY t.to_address ORDER BY tx_cnt DESC, t.to_address ASC LIMIT 25'
)

SQL_POLY_25M = (
    'SELECT m.slug AS mkt, COUNT(*) AS trades, '
    'CAST(ROUND(SUM(CAST(t.usd_amount AS DOUBLE)), 2) AS DECIMAL(18,2)) AS vol '
    'FROM poly_trades t JOIN poly_markets m ON t.condition_id = m.condition_id '
    'GROUP BY m.slug ORDER BY trades DESC, mkt ASC LIMIT 25'
)

SQL_CB_Q23 = (
    "SELECT SearchPhrase, MIN(URL) AS min_url, COUNT(*) AS c FROM hits "
    "WHERE URL LIKE '%google%' AND SearchPhrase <> '' "
    'GROUP BY SearchPhrase ORDER BY c DESC, SearchPhrase ASC LIMIT 10'
)

SQL_COMET_SIGKILL = (
    'WITH agg1 AS ('
    '  SELECT to_address, from_address, block_number, COUNT(*) AS c, SUM(gas) AS g '
    '  FROM eth_tx WHERE to_address IS NOT NULL AND from_address IS NOT NULL '
    '  GROUP BY to_address, from_address, block_number'
    '), joined AS ('
    '  SELECT a.to_address, a.from_address, a.c, a.g, d.seen_cnt '
    '  FROM agg1 a JOIN eth_addrs d ON a.to_address = d.addr'
    '), agg2 AS ('
    '  SELECT to_address, from_address, SUM(c) AS tc, SUM(g) AS tg, MAX(seen_cnt) AS sc '
    '  FROM joined GROUP BY to_address, from_address'
    ') SELECT to_address, SUM(tc) AS tx_cnt, COUNT(*) AS uniq_senders, SUM(tg) AS total_gas, MAX(sc) AS seen_cnt '
    'FROM agg2 GROUP BY to_address ORDER BY tx_cnt DESC, to_address ASC LIMIT 15'
)


def register_suite_b_views(spark: SparkSession, bucket: str) -> None:
    """Register all Suite B GCS Parquet tables as Spark temporary views."""
    base = f'gs://{bucket}/bench-suite-b'
    views = [
        (f'{base}/eth30m', 'eth30m'), (f'{base}/eth30m_addrs', 'eth30m_addrs'),
        (f'{base}/eth30m_wins', 'eth30m_wins'), (f'{base}/poly_trades', 'poly_trades'),
        (f'{base}/poly_markets', 'poly_markets'), (f'{base}/clickbench/hits.parquet', 'hits'),
    ]
    for uri, name in views:
        spark.read.parquet(uri).createOrReplaceTempView(name)


def execute_suite_b(spark: SparkSession, bucket: str) -> dict:
    """Execute cold + warm Suite B workloads and compare RangePrefixAgg vs RangeBucket."""
    register_suite_b_views(spark, bucket)
    queries = [
        ('eth30m_range_20k_prefix', SQL_ETH30M_RANGE), ('eth30m_skew_join', SQL_ETH30M_SKEW),
        ('poly_25m_join', SQL_POLY_25M), ('clickbench_100m_q23', SQL_CB_Q23),
    ]
    out = {f'{t}_{p}': time_cloud_query(spark, f'{t}_{p}', q).__dict__ for t, q in queries for p in ('cold', 'warm')}
    spark.conf.set('spark.flashpoint.rangePrefixAgg', 'false')
    spark.conf.set('spark.flashpoint.eagerRangeAgg', 'false')
    rb = time_cloud_query(spark, 'eth30m_range_20k_rangebucket', SQL_ETH30M_RANGE)
    assert rb.sha == out['eth30m_range_20k_prefix_warm']['sha']
    out[rb.label] = rb.__dict__
    return out


def execute_suite_c(spark: SparkSession, bucket: str) -> dict:
    """Run live Linux CometNativeShuffle query with durable GCS shuffle manifests."""
    base = f'gs://{bucket}/bench-cloud'
    register_normalized_view(spark, f'{base}/eth_tx', 'eth_tx')
    register_normalized_view(spark, f'{base}/eth_addrs', 'eth_addrs')
    rec = time_cloud_query(spark, 'comet_native_shuffle', SQL_COMET_SIGKILL)
    return rec.__dict__


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments for Suite A, B, C, or R2 cloud execution."""
    parser = argparse.ArgumentParser(description='16-vCPU GCP Spot Cloud Blitz runner (Suites A/B/C/R2).')
    parser.add_argument('--suite', choices=('a', 'b', 'c', 'r2'), default='b')
    parser.add_argument('--bucket', default=DEFAULT_BUCKET)
    parser.add_argument('--master', default=DEFAULT_MASTER)
    parser.add_argument('--native-so', default=DEFAULT_NATIVE_SO)
    parser.add_argument('--diit-glob', default='')
    parser.add_argument('--out', default='/tmp/suite_blitz_results.json')
    return parser.parse_args()


def sigkill_spark_extra(bucket: str) -> dict[str, str]:
    """Return durable CometNativeShuffle GCS config overrides for Suite C."""
    return {
        'spark.sql.autoBroadcastJoinThreshold': '-1',
        'spark.shuffle.sort.io.plugin.class': 'io.flashpoint.FlashpointShuffleDataIO',
        'spark.flashpoint.shuffle.durableUri': f'gs://{bucket}/durable-shuffle-comet-native',
        'spark.flashpoint.shuffle.asyncFlushMinBytes': '4096',
        'spark.comet.exec.shuffle.enabled': 'true',
        'spark.comet.exec.shuffle.mode': 'auto',
    }


def dispatch_suite(spark: SparkSession, args: argparse.Namespace) -> dict:
    """Dispatch the requested cloud benchmark suite on an open SparkSession."""
    if args.suite == 'a':
        return execute_suite_a(spark, args.bucket, args.diit_glob)
    if args.suite == 'c':
        return execute_suite_c(spark, args.bucket)
    if args.suite == 'r2':
        register_r2_views(spark, args.bucket)
        return {f'{t}_{p}': time_cloud_query(spark, f'{t}_{p}', q).__dict__ for t, q in R2_QUERIES for p in ('cold', 'warm')}
    return execute_suite_b(spark, args.bucket)


def main() -> None:
    """Entrypoint dispatching Suite A, B, C, or Round 2 260M+ mega-benchmarks."""
    require_cloud_spend('scripts/cloud_blitz/suite_b_torture.py')
    args = parse_args()
    overrides = {'a': {}, 'b': {}, 'c': sigkill_spark_extra(args.bucket), 'r2': AQORA_EXTRA_CONF}
    extra = overrides[args.suite]
    parts = SIGKILL_PARTITIONS if args.suite == 'c' else DEFAULT_PARTITIONS
    spark = open_cloud_spark(f'fp-suite-{args.suite}', parts, args.native_so, args.master, extra)
    result = dispatch_suite(spark, args)
    spark.stop()
    Path(args.out).write_text(json.dumps(result, indent=2), encoding='utf-8')


if __name__ == '__main__':
    main()
