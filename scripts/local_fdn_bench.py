#!/usr/bin/env python3
"""Run local $0 FDN Inbox benchmark + real Redset trace replay and write bench/local-fdn.md (#80)."""

from local_fdn.cost_model import format_redset_section, replay_redset_trace
from local_fdn.sim_runner import LocalFdnMetrics, run_local_fdn_sim
from local_spark import write_bench_report

LOCAL_HEADER = [
    '# Local $0 FDN Inbox Simulator & Real Redset Trace Replay (#80)',
    '',
    '## 1. Executed Local Benchmarks (2M Orders x 200K Customers + 100K Delta, $0 Cloud)',
    '',
    '| Path | Measured Latency | Slice Size | SHA-256 Parity |',
    '|---|---:|---:|---|',
]


def _verify_parity(m: LocalFdnMetrics) -> None:
    if len({m.baseline_sha, m.parquet_sha, m.vortex_sha, m.spark_sha}) != 1:
        raise RuntimeError(f'SHA mismatch: base={m.baseline_sha} pq={m.parquet_sha} vx={m.vortex_sha} sp={m.spark_sha}')
    if m.delta_inbox_sha != m.delta_baseline_sha:
        raise RuntimeError(f'Delta SHA mismatch: base={m.delta_baseline_sha} inbox={m.delta_inbox_sha}')


def _format_local_rows(m: LocalFdnMetrics) -> list[str]:
    return [
        f'| Python Row Fetch (`fetchall()`) | {m.row_fetch_ms} ms | {m.adbc_rows:,} filtered rows | — |',
        f'| **Real Apache Arrow ADBC** (`duckdb_adbc_init` C-API) | **{m.adbc_fetch_ms} ms** (**{m.adbc_speedup_x}x faster**) | {m.adbc_rows:,} filtered rows | row-count verified |',
        f'| In-Process Arrow (`to_arrow_table()`) | {m.arrow_fetch_ms} ms (**{m.arrow_speedup_x}x faster**) | {m.adbc_rows:,} filtered rows | row-count verified |',
        f'| Gear-1 DuckDB Parquet (NVMe) | {m.parquet_scan_ms} ms | {m.parquet_mb} MB | `{m.parquet_sha}` |',
        f'| Gear-1 DuckDB Vortex (NVMe) | {m.vortex_scan_ms} ms | {m.vortex_mb} MB | `{m.vortex_sha}` |',
        f'| Gear-2 Local Spark 4.0.2 Parquet | {m.spark_scan_ms} ms | {m.parquet_mb} MB | `{m.spark_sha}` |',
        f'| Differential Window Delta (+100K Day-31 rows) | incremental append | Day-31 only | `{m.delta_inbox_sha}` == `{m.delta_baseline_sha}` |',
        '',
    ]


def main() -> None:
    metrics = run_local_fdn_sim()
    _verify_parity(metrics)
    redset = replay_redset_trace()
    lines = LOCAL_HEADER + _format_local_rows(metrics) + format_redset_section(redset)
    write_bench_report('local-fdn.md', lines)


if __name__ == '__main__':
    main()
