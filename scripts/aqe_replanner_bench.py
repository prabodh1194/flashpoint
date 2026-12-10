#!/usr/bin/env python3
"""Benchmark #82: Compiled Scala AqoraBushyJoinOrderRule vs Stock Spark AQE=true on real HF ETH."""

import argparse
import os
import subprocess
import sys
from dataclasses import dataclass

from local_spark import REPO_ROOT, TimedSqlRun, run_parquet_views_sql, write_bench_report
from torture_suite.datasets import ETH_ADDRS_PQ, ETH_SPARK_PQ, ensure_real_hf_shards

EXT_JAR = os.path.join(REPO_ROOT, 'driver', 'ext', 'target', 'flashpoint-plan-ext-0.1.0.jar')
SPARK_PARTITIONS = 16
ETH_VIEWS = {'eth_tx': ETH_SPARK_PQ, 'eth_addrs': ETH_ADDRS_PQ}

AQE_JOIN_SQL = (
    'SELECT a.first_blk, COUNT(*) AS tx_cnt, ROUND(AVG(t.gas_price), 2) AS avg_gas '
    'FROM eth_tx t JOIN eth_addrs a ON t.to_address = a.addr '
    'WHERE a.seen_cnt >= 50 AND t.receipt_status = 1 '
    'GROUP BY a.first_blk ORDER BY tx_cnt DESC, a.first_blk ASC LIMIT 15'
)

STOCK_AQE_CONF = {
    'spark.sql.adaptive.enabled': 'true',
    'spark.sql.adaptive.skewJoin.enabled': 'true',
    'spark.sql.autoBroadcastJoinThreshold': '-1',
}

FP_AQORA_CONF = {
    'spark.jars': EXT_JAR,
    'spark.driver.extraClassPath': EXT_JAR,
    'spark.sql.extensions': 'io.flashpoint.FlashpointPlanExtensions',
    'spark.sql.adaptive.enabled': 'true',
    'spark.sql.adaptive.skewJoin.enabled': 'true',
    'spark.sql.autoBroadcastJoinThreshold': '-1',
    'spark.flashpoint.aqoraHashMb': '128',
    'spark.flashpoint.runtimeBroadcastMb': '64',
    'spark.flashpoint.runtimeFilter': 'true',
}


@dataclass(frozen=True, kw_only=True)
class ScalaAqeBench:
    stock_aqe_ms: float
    fp_aqora_ms: float
    speedup_x: float
    parity_sha: str


def _spawn_probe(mode: str) -> TimedSqlRun:
    out = subprocess.check_output([sys.executable, __file__, '--probe', mode], text=True)
    ms_s, sha = out.strip().splitlines()[-1].split(',')
    return TimedSqlRun(elapsed_ms=float(ms_s), sha=sha)


def _format_report(r: ScalaAqeBench) -> list[str]:
    return [
        '# Mid-Flight AQE Stage-Feedback Re-Planner — Compiled Scala Rule (#82)',
        '',
        'Executed in isolated JVMs on **real** Hugging Face Ethereum mainnet transactions (`787,722` rows, `11,079:1` skew) with `spark.sql.adaptive.enabled=true` on BOTH sides.',
        '',
        '| Engine (`AQE=true`, warm JVM) | Latency (ms) | Speedup vs Stock AQE | Parity SHA-256 |',
        '|---|---:|---:|---|',
        f'| Stock Spark 4.0.2 AQE (`skewJoin=true`) | {r.stock_aqe_ms} | 1.00x | `{r.parity_sha}` |',
        f'| Flashpoint `AqoraBushyJoinOrderRule` + `RuntimeBroadcastFilterRule` | {r.fp_aqora_ms} | **{r.speedup_x}x** | `{r.parity_sha}` |',
        '',
    ]


def _run_all() -> None:
    ensure_real_hf_shards()
    stock, fp = _spawn_probe('stock'), _spawn_probe('fp')
    if stock.sha != fp.sha:
        raise RuntimeError(f'Scala AQORA parity mismatch: stock={stock.sha} fp={fp.sha}')
    res = ScalaAqeBench(
        stock_aqe_ms=stock.elapsed_ms, fp_aqora_ms=fp.elapsed_ms,
        speedup_x=round(stock.elapsed_ms / fp.elapsed_ms, 2), parity_sha=fp.sha,
    )
    write_bench_report('aqe-replanner.md', _format_report(res))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument('--probe', choices=('all', 'stock', 'fp'), default='all')
    args = parser.parse_args()
    if args.probe == 'all':
        _run_all()
        return
    conf = STOCK_AQE_CONF if args.probe == 'stock' else FP_AQORA_CONF
    p = run_parquet_views_sql(f'fp-{args.probe}-aqe', SPARK_PARTITIONS, ETH_VIEWS, AQE_JOIN_SQL, conf, warmup=True)
    print(f'{p.elapsed_ms},{p.sha}')


if __name__ == '__main__':
    main()
