#!/usr/bin/env python3
"""Run local $0 FDN Inbox benchmark + Snowset/Redset cost model and write bench/local-fdn.md (#80)."""

import os

from local_fdn.cost_model import format_cost_table, simulate_burst_curve
from local_fdn.sim_runner import LocalFdnMetrics, run_local_fdn_sim

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUTPUT_PATH = os.path.join(REPO_ROOT, 'bench', 'local-fdn.md')
SMALL_BI_GB = 10.0
SMALL_BI_EXEC_S = 6.0
HEAVY_JOIN_GB = 80.0
HEAVY_JOIN_EXEC_S = 90.0


def _verify_parity(m: LocalFdnMetrics) -> None:
    if len({m.baseline_sha, m.parquet_sha, m.vortex_sha, m.spark_sha}) != 1:
        raise RuntimeError(f'SHA mismatch: base={m.baseline_sha} pq={m.parquet_sha} vx={m.vortex_sha} sp={m.spark_sha}')
    if m.delta_inbox_sha != m.delta_baseline_sha:
        raise RuntimeError(f'Delta SHA mismatch: base={m.delta_baseline_sha} inbox={m.delta_inbox_sha}')


def _format_local_rows(m: LocalFdnMetrics) -> list[str]:
    return [
        f'| Pruned Transfer: Row Fetch (JDBC-like) | {m.row_fetch_ms} ms | 1M filtered rows | — |',
        f'| Pruned Transfer: Arrow Columnar (ADBC-like) | {m.arrow_fetch_ms} ms (**{m.arrow_speedup_x}x faster**) | 1M filtered rows | — |',
        f'| Gear-1 DuckDB Parquet (NVMe) | {m.parquet_scan_ms} ms | {m.parquet_mb} MB | `{m.parquet_sha}` |',
        f'| Gear-1 DuckDB Vortex (NVMe) | {m.vortex_scan_ms} ms | {m.vortex_mb} MB | `{m.vortex_sha}` |',
        f'| Gear-2 Local Spark 4.0.2 Parquet | {m.spark_scan_ms} ms | {m.parquet_mb} MB | `{m.spark_sha}` |',
        f'| Differential Window Delta (+100K Day-31 rows) | incremental append | Day-31 only | `{m.delta_inbox_sha}` == `{m.delta_baseline_sha}` |',
    ]


LOCAL_HEADER = [
    '# Local $0 FDN Inbox Simulator & Analytical Cost Model (#80)',
    '',
    '## 1. Executed Local Benchmarks (2M Orders x 200K Customers + 100K Delta, $0 Cloud)',
    '',
    '| Path | Measured Latency | Slice Size | SHA-256 Parity |',
    '|---|---:|---:|---|',
]
COST_HEADER = [
    '',
    '## 2. Analytical Snowset/Redset Burst & PVLDB Spill-Cliff Cost Model',
    '',
    '- Snowflake: XS `$2.00/hr`, Small `$4.00/hr` (60s min floor), Medium `$8.00/hr` (`>16 GB` spill cliff).',
    '- Flashpoint: Gear-1 `$0.169/hr` (`<50 GB`), Gear-2 16-vCPU `$0.55/hr` (driver+SSD+NVMe+IP).',
    '',
]


def _format_local_section(m: LocalFdnMetrics) -> list[str]:
    return LOCAL_HEADER + _format_local_rows(m) + COST_HEADER


def main() -> None:
    metrics = run_local_fdn_sim()
    _verify_parity(metrics)
    lines = _format_local_section(metrics)
    lines += format_cost_table('Scenario A: 10 GB BI Burst (Gear-1 DuckDB/Vortex, 6s FDN exec)', simulate_burst_curve(SMALL_BI_GB, SMALL_BI_EXEC_S))
    lines += format_cost_table('Scenario B: 80 GB Skewed Join Burst (Gear-2 16-vCPU Spot vs SF Spill Cliff)', simulate_burst_curve(HEAVY_JOIN_GB, HEAVY_JOIN_EXEC_S))
    os.makedirs(os.path.dirname(OUTPUT_PATH), exist_ok=True)
    with open(OUTPUT_PATH, 'w') as fh:
        fh.write('\n'.join(lines))
    print('\n'.join(lines))


if __name__ == '__main__':
    main()
