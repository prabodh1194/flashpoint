#!/usr/bin/env python3
"""Run #81 on REAL Hugging Face Ethereum Parquet shard and write bench/torture-local.md."""

from local_spark import write_bench_report
from torture_suite.datasets import ensure_real_hf_shards
from torture_suite.runner import TortureResult, run_torture_suite

HEADER = [
    '# Pathological Real-World Torture Suite — Real Hugging Face Parquet (#81)',
    '',
    'Source: `hilbium/ethereum-transactions` (`eth_transactions_2018-05-02_00000.parquet`, `111 MB`, `787,722` real mainnet txs, `11,079:1` `to_address` skew). Zero synthetic rows.',
    '',
    '| Real Dataset Workload | Engine Mechanism | Stock Spark (ms) | Flashpoint (ms) | Speedup | Parity SHA-256 |',
    '|---|---|---:|---:|---:|---|',
]


def _fmt_row(r: TortureResult) -> str:
    return f'| {r.name} | {r.pattern} | {r.stock_ms} | {r.opt_ms} | **{r.speedup_x}x** | `{r.parity_sha}` |'


def main() -> None:
    ensure_real_hf_shards()
    results = run_torture_suite()
    lines = HEADER + [_fmt_row(r) for r in results]
    write_bench_report('torture-local.md', lines)


if __name__ == '__main__':
    main()
