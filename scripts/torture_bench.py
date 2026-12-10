#!/usr/bin/env python3
"""Run local $0 pathological torture suite and write bench/torture-local.md (#81)."""

from local_spark import write_bench_report
from torture_suite.datasets import seed_torture_shards
from torture_suite.runner import TortureResult, run_torture_suite

HEADER = [
    '# Pathological Real-World Torture Suite — $0 Local Shards (#81)',
    '',
    'Auto-broadcast disabled (`spark.sql.autoBroadcastJoinThreshold=-1`) to expose real multi-GB join mechanics.',
    '',
    '| Workload | Rewrite Pattern | Stock Spark (ms) | Flashpoint Rewrite (ms) | Speedup | Parity SHA-256 |',
    '|---|---|---:|---:|---:|---|',
]

SPILL_MODEL = [
    '',
    '## PVLDB 2026 Analytical Spill-Cliff Scaling (Full Public Scale)',
    '',
    '| Dataset (Public Scale) | Skew / Join Hazard | Snowflake Small (16 GB/worker) | Flashpoint 16-vCPU + Rewrite |',
    '|---|---|---|---|',
    '| `BlockDB/ETH` (6.16B rows, 825 GB) | `10,000:1` USDT/Uniswap router skew | Single-worker hash partition >16 GB -> remote disk spill | NULL-safe `SplitJoin` isolates hot routers; light keys stay balanced |',
    '| `SII-WANGZJ/Polymarket` (6.6B rows, 279 GB) | Interval range join (`ts BETWEEN start AND end`) | Nested-loop / range blow-up | `RangeBucket` discrete bucket equi-join |',
    '| `IMDB/JOB` + `StackOverflow` (25 GB) | 8–17 way skewed graph joins | Cardinality miss -> intermediate blow-up | `Yannakakis` semi-join + pre-aggregation keeps intermediates linear |',
    '',
]


def _fmt_row(r: TortureResult) -> str:
    return (
        f'| {r.name} | {r.pattern} | {r.stock_ms} | {r.opt_ms} | '
        f'**{r.speedup_x}x** | `{r.opt_sha}` |'
    )


def main() -> None:
    data_dir = seed_torture_shards()
    results = run_torture_suite(data_dir)
    lines = HEADER + [_fmt_row(r) for r in results] + SPILL_MODEL
    write_bench_report('torture-local.md', lines)


if __name__ == '__main__':
    main()
