#!/usr/bin/env python3
"""Run #81 on REAL Hugging Face ETH + StackOverflow Parquet shards and write bench/torture-local.md."""

import argparse

from local_spark import write_bench_report
from torture_suite.datasets import ensure_real_hf_shards
from torture_suite.runner import TortureResult, run_single_probe, run_torture_suite

HEADER = [
    '# Pathological Real-World Torture Suite — Real Hugging Face Parquet (#81)',
    '',
    'Sources (0 synthetic rows, 3-run median in isolated JVMs):',
    '- `hilbium/ethereum-transactions` (`eth_transactions_2018-05-02_00000.parquet`, `111 MB`, `787,722` real mainnet txs, `11,079:1` `to_address` skew)',
    '- `mikex86/stackoverflow-posts` (`stackoverflow-posts-00000-of-00058.parquet`, `390 MB`, `1,000,000` real posts)',
    '',
    '| Real Dataset Workload | Engine Mechanism | Verified EXPLAIN Plan Diff | Stock (ms) | Flashpoint (ms) | Speedup | Parity SHA-256 |',
    '|---|---|---|---:|---:|---:|---|',
]


def _fmt_row(r: TortureResult) -> str:
    return (
        f'| {r.name} | {r.mechanism} | `{r.plan_proof}` | {r.stock_ms} | {r.fp_ms} | '
        f'**{r.speedup_x}x** | `{r.parity_sha}` |'
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument('--probe', default='all')
    args = parser.parse_args()
    if args.probe != 'all':
        run_single_probe(args.probe)
        return
    ensure_real_hf_shards()
    results = run_torture_suite(__file__)
    write_bench_report('torture-local.md', HEADER + [_fmt_row(r) for r in results])


if __name__ == '__main__':
    main()
