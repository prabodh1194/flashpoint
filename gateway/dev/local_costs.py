"""In-memory meters and synthetic Cost Center fixtures for local_dev."""

import datetime
import time

from application import meters
from dev import local_acl
from dev.local_store import warehouses_db
from domain.models import pick
from infrastructure import cost_data

DEFAULT_GATEWAY_AGE_DAYS = 60
LOCAL_EBS_SIZE_GB = 20
DEFAULT_COST_DAYS = 30
BASELINE_BASE_USD = 0.08
BASELINE_STEP_USD = 0.02
BASELINE_MOD = 10
BASELINE_STRIDE = 7
USD_ROUND_DIGITS = 4

_meter_db: dict[str, dict[str, dict]] = {}


def _meter_accrue(warehouse_name: str, seconds: float, cost_usd: float) -> None:
    day = time.strftime('%Y-%m-%d')
    by_day = _meter_db.setdefault(warehouse_name, {})
    row = by_day.setdefault(day, {'compute_seconds': 0.0, 'cost_usd': 0.0})
    row['compute_seconds'] += seconds
    row['cost_usd'] += cost_usd


def _meter_list() -> dict[str, dict[str, dict]]:
    return {name: {day: dict(row) for day, row in days.items()} for name, days in _meter_db.items()}


def _task_entry(arn: str, role: str, capacity: str, start: object) -> dict:
    return {
        'arn': arn,
        'role': role,
        'capacity': capacity,
        'cpu': '2048',
        'memory': '8192',
        'started_at': start,
    }


def _append_wh_tasks(rows: list[dict], wh: dict) -> None:
    if pick(wh, 'status', '') != 'running' or not pick(wh, 'task_arn', ''):
        return
    ts = pick(wh, 'session_started_at', 0.0) or 0.0
    start = datetime.datetime.fromtimestamp(ts) if ts else None
    rows.append(_task_entry(wh['task_arn'], 'spark-connect', 'FARGATE', start))
    for arn in pick(wh, 'executor_arns', []) or []:
        rows.append(_task_entry(arn, 'spark-executor', 'FARGATE_SPOT', start))


def _local_tasks() -> list[dict]:
    rows: list[dict] = []
    for wh in warehouses_db().values():
        _append_wh_tasks(rows, wh)
    return rows


def _local_instances() -> list[dict]:
    return [
        {
            'id': 'i-local-gateway',
            'type': 't4g.small',
            'state': 'running',
            'launch_time': datetime.datetime.now()
            - datetime.timedelta(days=DEFAULT_GATEWAY_AGE_DAYS),
            'tags': {'Name': 'flashpoint-local-gateway', 'Project': 'flashpoint'},
        }
    ]


def _local_volumes() -> list[dict]:
    return [
        {'id': 'vol-local-root', 'state': 'in-use', 'size_gb': LOCAL_EBS_SIZE_GB, 'type': 'gp3'}
    ]


def _local_tagged() -> list[dict]:
    return [
        {
            'arn': 'arn:aws:dynamodb:us-east-1:000000000000:table/local-warehouses',
            'tags': {'Project': 'flashpoint'},
        },
        {
            'arn': 'arn:aws:dynamodb:us-east-1:000000000000:table/local-meters',
            'tags': {'Project': 'flashpoint'},
        },
        {
            'arn': 'arn:aws:logs:us-east-1:000000000000:log-group:/flashpoint/driver',
            'tags': {'Project': 'flashpoint'},
        },
        {'arn': 'arn:aws:s3:::local-bucket', 'tags': {'Project': 'flashpoint'}},
    ]


def _local_daily(days: int = DEFAULT_COST_DAYS) -> list[dict]:
    today = datetime.date.today()
    live_total = sum(
        row['cost_usd'] for days_map in _meter_db.values() for row in days_map.values()
    )
    out: list[dict] = []
    for idx in range(days - 1, -1, -1):
        baseline = BASELINE_BASE_USD + ((idx * BASELINE_STRIDE) % BASELINE_MOD) * BASELINE_STEP_USD
        if idx == 0:
            baseline += live_total
        out.append(
            {
                'date': (today - datetime.timedelta(days=idx)).isoformat(),
                'total_usd': round(baseline, USD_ROUND_DIGITS),
            }
        )
    return out


def install_local_costs() -> None:
    meters.accrue = _meter_accrue  # ty: ignore[invalid-assignment]
    meters.list_meters = _meter_list  # ty: ignore[invalid-assignment]
    local_acl.install_local_acl()
    cost_data.list_running_tasks = _local_tasks  # ty: ignore[invalid-assignment]
    cost_data.list_instances = _local_instances  # ty: ignore[invalid-assignment]
    cost_data.list_volumes = _local_volumes  # ty: ignore[invalid-assignment]
    cost_data.list_tagged_resources = _local_tagged  # ty: ignore[invalid-assignment]
    cost_data.get_daily_cost = _local_daily  # ty: ignore[invalid-assignment]
