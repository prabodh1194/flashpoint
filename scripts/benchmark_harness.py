#!/usr/bin/env python3
"""Reproducible Flashpoint gateway benchmark harness (#7): baseline vs optimized latency, cost & SHA."""

import json
import sys
import urllib.request

GATEWAY = 'http://localhost:8080'

DEFAULT_QUERIES = [
    'SELECT c.region, COUNT(*) AS cnt, ROUND(SUM(o.amount), 2) AS rev '
    'FROM orders o JOIN customers c ON o.customer_id = c.customer_id GROUP BY c.region ORDER BY c.region',
    'SELECT c.tier, COUNT(DISTINCT o.customer_id) AS buyers, COUNT(*) AS txns '
    'FROM orders o JOIN customers c ON o.customer_id = c.customer_id GROUP BY c.tier ORDER BY c.tier',
]


def _post(path: str, body: dict) -> dict:
    req = urllib.request.Request(
        f'{GATEWAY}{path}',
        data=json.dumps(body).encode(),
        headers={'Content-Type': 'application/json'},
        method='POST',
    )
    with urllib.request.urlopen(req, timeout=180) as resp:
        return json.load(resp)


def _bench_query(warehouse: str, idx: int, sql: str) -> str:
    opt = _post(f'/warehouses/{warehouse}/query/optimize', {'sql': sql})
    pinned_run = _post(f'/warehouses/{warehouse}/query', {'sql': sql})
    cost = f"${pinned_run['estimated_cost_usd']:.6f}"
    return (
        f"| Q{idx} | {opt['baseline_ms']} | {opt['bespoke_ms']} | {opt['speedup']}x | "
        f"{pinned_run['duration_ms']} | {cost} | `{opt['verified_sha']}` |"
    )


def run_benchmark(warehouse: str) -> None:
    """Execute queries through optimize + pinned execution and print markdown summary."""
    print('| Query | Baseline (ms) | Bespoke (ms) | Speedup | Pinned (ms) | Est. Cost | SHA-256 |')
    print('|---|---:|---:|---:|---:|---:|---|')
    rows = [_bench_query(warehouse, idx, sql) for idx, sql in enumerate(DEFAULT_QUERIES, start=1)]
    print('\n'.join(rows))


if __name__ == '__main__':
    run_benchmark(sys.argv[1] if len(sys.argv) > 1 else 'demo')
