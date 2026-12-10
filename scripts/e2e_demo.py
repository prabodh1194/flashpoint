#!/usr/bin/env python3
"""Flashpoint local e2e demo.

Recreates the blog-post scenario entirely on a laptop: local Spark Connect
server + seeded demo data (1M customers, 10M orders) + gateway, then runs the
join/group-by query and prints its query profile summary.

Usage:
    python scripts/e2e_demo.py            # full run (boots everything)
    python scripts/e2e_demo.py --keep     # leave processes running
    python scripts/e2e_demo.py --reseed   # regenerate demo data
    python scripts/e2e_demo.py --skip-seed
"""

import argparse
import functools
import json
import os
import signal
import subprocess

from demo_checks import verify_platform_features
from demo_net import BOLD, DIM, GREEN, RESET, http_json, say, warn
from demo_steps import (
    GATEWAY_PORT,
    LOG_DIR,
    SPARK_UI_PORT,
    boot_gateway,
    boot_spark_connect,
    ensure_venv,
    seed_data,
    setup_demo_warehouse,
)

MIN_PROFILE_NODES = 5
SAMPLE_ROWS_LIMIT = 3
QUERY = """SELECT c.region, count(*) AS cnt
FROM orders o JOIN customers c ON o.customer_id = c.customer_id
GROUP BY c.region
ORDER BY cnt DESC"""


def _print_query_summary(resp: dict) -> None:
    profile: dict = {}
    if 'profile' in resp and resp['profile']:
        profile = resp['profile']
    nodes: list[dict] = []
    if 'nodes' in profile:
        nodes = profile['nodes']
    treated = sum(1 for n in nodes if 'treatments' in n and n['treatments'])
    print(f'\n{BOLD}query id:{RESET}   {resp["query_id"]}')
    print(f'{BOLD}columns:{RESET}    {resp["columns"]}')
    print(f'{BOLD}rows:{RESET}       {resp["row_count"]} — {resp["rows"][:SAMPLE_ROWS_LIMIT]}')
    print(f'{BOLD}duration:{RESET}   {resp["duration_ms"]} ms')
    print(f'{BOLD}profile:{RESET}    {len(nodes)} nodes, {treated} with column treatments')
    root = next((n['name'] for n in nodes if n['name'].startswith('AdaptiveSparkPlan')), '—')
    print(f'{DIM}          plan tree root: {root}{RESET}')
    if len(nodes) < MIN_PROFILE_NODES or not treated:
        warn('profile looks thin — check Spark UI logs; the tree grows once the data is read')


def run_query() -> str:
    base = f'http://127.0.0.1:{GATEWAY_PORT}'
    setup_demo_warehouse(base)
    say('step 5/5', 'running the join/group-by query')
    resp = http_json('POST', f'{base}/warehouses/demo/query', json.dumps({'sql': QUERY}).encode())
    _print_query_summary(resp)
    verify_platform_features(base, resp['query_id'], resp, QUERY)
    return resp['query_id']


def _stop_children(children: list[subprocess.Popen]) -> None:
    for proc in children:
        if proc.poll() is None:
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)


def _terminate_on_signal(children: list[subprocess.Popen], _sig: int, _frm: object) -> None:
    _stop_children(children)
    print(f'\n{DIM}stopped demo processes (--keep to leave them running){RESET}')
    raise SystemExit(0)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument('--keep', action='store_true', help='leave Spark Connect + gateway running on exit')
    parser.add_argument('--exit', action='store_true', help='stop demo servers and exit 0 after verification')
    parser.add_argument('--reseed', action='store_true', help='regenerate demo data even if present')
    parser.add_argument('--skip-seed', action='store_true', help='skip data seeding (must already exist)')
    return parser.parse_args()


def _seed_mode(args: argparse.Namespace) -> str:
    if args.skip_seed:
        return 'skip'
    if args.reseed:
        return 'reseed'
    return 'normal'


def _register_signals(children: list[subprocess.Popen]) -> None:
    handler = functools.partial(_terminate_on_signal, children)
    signal.signal(signal.SIGINT, handler)
    signal.signal(signal.SIGTERM, handler)


def _finish_demo(args: argparse.Namespace, children: list[subprocess.Popen]) -> None:
    if args.exit:
        _stop_children(children)
    elif not args.keep:
        print(f'\n{DIM}press Ctrl-C to stop the demo servers{RESET}')
        signal.pause()


def main() -> None:
    args = _parse_args()
    os.makedirs(LOG_DIR, exist_ok=True)
    children: list[subprocess.Popen] = []
    _register_signals(children)
    print(f'{BOLD}Flashpoint local e2e demo{RESET} {DIM}(docs/quickstart.html){RESET}')
    ensure_venv()
    boot_spark_connect(children)
    seed_data(_seed_mode(args))
    boot_gateway(children)
    qid = run_query()
    print(f'\n{GREEN}{BOLD}done.{RESET}\n{DIM}  Spark UI : http://localhost:{SPARK_UI_PORT}')
    print(f'  Gateway  : http://localhost:{GATEWAY_PORT}/docs\n  Profile  : #/history/{qid}{RESET}')
    _finish_demo(args, children)


if __name__ == '__main__':
    main()
