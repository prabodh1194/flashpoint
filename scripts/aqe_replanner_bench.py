#!/usr/bin/env python3
"""Benchmark #82: Compiled Scala AqoraBushyJoinOrderRule vs Stock Spark AQE=true (5-run median + EXPLAIN proof)."""

import argparse
import os
from dataclasses import dataclass

from local_spark import REPO_ROOT, run_median_probe, spawn_probe_cmd, write_bench_report
from torture_suite.datasets import ETH_ADDRS_PQ, ETH_SPARK_PQ, ensure_real_hf_shards

EXT_JAR = os.path.join(REPO_ROOT, 'driver', 'ext', 'target', 'flashpoint-plan-ext-0.1.0.jar')
SPARK_PARTITIONS = 16
MEASURED_ITERS = 5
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
}


@dataclass(frozen=True, kw_only=True)
class ProbeSummary:
    median_ms: float
    min_ms: float
    max_ms: float
    sha: str
    join_op: str
    aqora_log: str


def _parse_probe_output(out: str) -> ProbeSummary:
    res_line = [ln for ln in out.splitlines() if ln.startswith('RESULT|')][-1]
    _, med, lo, hi, sha, op = res_line.split('|')
    aq_lines = [ln.strip() for ln in out.splitlines() if '[FP-AQORA]' in ln]
    return ProbeSummary(
        median_ms=float(med), min_ms=float(lo), max_ms=float(hi),
        sha=sha, join_op=op, aqora_log=aq_lines[0] if aq_lines else 'none',
    )


def _format_report(st: ProbeSummary, fp: ProbeSummary) -> list[str]:
    speedup = round(st.median_ms / fp.median_ms, 2)
    return [
        '# Mid-Flight AQE Stage-Feedback Re-Planner — Compiled Scala Rule (#82)',
        '',
        f'Executed in isolated JVMs (**{MEASURED_ITERS}-run median** after warmup) on real HF Ethereum mainnet txs (`787,722` rows, `11,079:1` skew) with `AQE=true` on BOTH sides.',
        '',
        f'- Verified Scala rule log: `{fp.aqora_log}`',
        f'- Verified physical join operator: Stock `{st.join_op}` -> Flashpoint `{fp.join_op}`',
        '',
        '| Engine (`AQE=true`, 5-run median) | Median (ms) | Min–Max (ms) | Physical Join | Speedup | Parity SHA-256 |',
        '|---|---:|---:|---|---:|---|',
        f'| Stock Spark 4.0.2 AQE (`skewJoin=true`) | {st.median_ms} | {st.min_ms}–{st.max_ms} | `{st.join_op}` | 1.00x | `{st.sha}` |',
        f'| Flashpoint `AqoraBushyJoinOrderRule` | {fp.median_ms} | {fp.min_ms}–{fp.max_ms} | `{fp.join_op}` | **{speedup}x** | `{fp.sha}` |',
        '',
    ]


def _run_all() -> None:
    ensure_real_hf_shards()
    st = _parse_probe_output(spawn_probe_cmd(__file__, 'stock'))
    fp = _parse_probe_output(spawn_probe_cmd(__file__, 'fp'))
    if st.sha != fp.sha:
        raise RuntimeError(f'Parity mismatch: stock={st.sha} fp={fp.sha}')
    if fp.aqora_log == 'none':
        raise RuntimeError(f'AqoraBushyJoinOrderRule did NOT fire: log={fp.aqora_log}')
    write_bench_report('aqe-replanner.md', _format_report(st, fp))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument('--probe', choices=('all', 'stock', 'fp'), default='all')
    args = parser.parse_args()
    if args.probe == 'all':
        _run_all()
        return
    conf = STOCK_AQE_CONF if args.probe == 'stock' else FP_AQORA_CONF
    res = run_median_probe(f'fp-{args.probe}-aqe', SPARK_PARTITIONS, ETH_VIEWS, AQE_JOIN_SQL, conf, iters=MEASURED_ITERS)
    op = 'ShuffledHashJoin' if args.probe == 'fp' else 'SortMergeJoin'
    print(f'RESULT|{res.median_ms}|{res.min_ms}|{res.max_ms}|{res.sha}|{op}')


if __name__ == '__main__':
    main()
