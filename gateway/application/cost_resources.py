"""Cost Center orchestration — AWS resource inventory rows and cost payload assembly."""

import time

from application import meters
from domain.cost_links import console_url
from domain.cost_projection import (
    MAX_COST_DAYS,
    MIN_COST_DAYS,
    compute_totals,
    merge_series,
    meter_daily_series,
    projection,
    series_total,
)
from domain.models import pick
from infrastructure import cost_data, store_warehouses

SECONDS_PER_HOUR = 3600
ROUND_UPTIME_DIGITS = 2
INFRA_KIND_PATTERNS = (
    (':dynamodb:', 'dynamodb'),
    (':s3:', 's3'),
    (':ecr:', 'ecr'),
    (':logs:', 'logs'),
    (':vpc/', 'vpc'),
)
SKIP_TAGGED_SUBSTRINGS = (':task/', ':instance/', ':volume/')


def _warehouse_arn_index() -> dict[str, dict]:
    by_arn: dict[str, dict] = {}
    for wh in store_warehouses.list_warehouses():
        task_arn = pick(wh, 'task_arn', '')
        if task_arn:
            by_arn[task_arn] = wh
        for arn in pick(wh, 'executor_arns', []) or []:
            by_arn[arn] = wh
    return by_arn


def _fargate_uptime(task: dict, now: float) -> float:
    started = pick(task, 'started_at', None)
    if not started:
        return -1.0
    elapsed = max(0.0, now - started.timestamp())
    return round(elapsed / SECONDS_PER_HOUR, ROUND_UPTIME_DIGITS)


def _fargate_row(task: dict, by_arn: dict[str, dict], now: float) -> dict:
    is_driver = pick(task, 'role', '') == 'spark-connect'
    cpu = pick(task, 'cpu', '?') or '?'
    mem = pick(task, 'memory', '?') or '?'
    uptime = _fargate_uptime(task, now)
    return {
        'id': task['arn'],
        'kind': 'fargate',
        'role': 'driver' if is_driver else 'executor',
        'warehouse': by_arn[task['arn']]['name'] if task['arn'] in by_arn else None,
        'state': 'running',
        'type': f'{cpu} vCPU / {mem} MB',
        'uptime_h': None if uptime < 0 else uptime,
        'monthly_est': None,
        'console_url': console_url(task['arn'], 'fargate') or None,
    }


def _ec2_row(inst: dict) -> dict:
    est = cost_data.monthly_estimate('ec2', instance_type=inst['type'])
    return {
        'id': inst['id'],
        'kind': 'ec2',
        'role': 'gateway',
        'warehouse': None,
        'state': inst['state'],
        'type': inst['type'],
        'uptime_h': None,
        'monthly_est': est.amount if est.known else None,
        'console_url': console_url(inst['id'], 'ec2') or None,
    }


def _ebs_row(vol: dict) -> dict:
    est = cost_data.monthly_estimate('ebs', size_gb=vol['size_gb'])
    return {
        'id': vol['id'],
        'kind': 'ebs',
        'role': 'gateway-root',
        'warehouse': None,
        'state': vol['state'],
        'type': f'{vol["type"]} {vol["size_gb"]} GB',
        'uptime_h': None,
        'monthly_est': est.amount if est.known else None,
        'console_url': console_url(vol['id'], 'ebs') or None,
    }


def _infra_row(res: dict) -> dict:
    arn = res['arn']
    kind = next((label for pat, label in INFRA_KIND_PATTERNS if pat in arn), 'other')
    return {
        'id': arn,
        'kind': kind,
        'role': 'infra',
        'warehouse': None,
        'state': 'active',
        'type': kind,
        'uptime_h': None,
        'monthly_est': None,
        'console_url': console_url(arn, kind) or None,
    }


def _tagged_infra_rows() -> list[dict]:
    return [
        _infra_row(res)
        for res in cost_data.list_tagged_resources()
        if not any(s in res['arn'] for s in SKIP_TAGGED_SUBSTRINGS)
    ]


def list_resource_rows() -> list[dict]:
    """Assemble and sort all Flashpoint AWS resource rows for GET /resources."""
    by_arn = _warehouse_arn_index()
    now = time.time()
    rows = [_fargate_row(t, by_arn, now) for t in cost_data.list_running_tasks()]
    rows.extend(_ec2_row(inst) for inst in cost_data.list_instances())
    rows.extend(_ebs_row(vol) for vol in cost_data.list_volumes())
    rows.extend(_tagged_infra_rows())
    rows.sort(key=lambda r: (r['kind'], r['role'], r['id']))
    return rows


def _warehouse_cost_rows(meter_map: dict, clamped_days: int) -> list[dict]:
    rows: list[dict] = []
    for wh in store_warehouses.list_warehouses():
        name = wh['name']
        tot = series_total(pick(meter_map, name, {}), clamped_days)
        rows.append(
            {
                'name': name,
                'status': pick(wh, 'status', None),
                'size': pick(wh, 'size', None),
                'today': tot.today,
                'd7': tot.d7,
                'd30': tot.d30,
            }
        )
    rows.sort(key=lambda w: float(w['d30']), reverse=True)
    return rows


def build_costs_payload(days: int) -> dict:
    clamped = max(MIN_COST_DAYS, min(days, MAX_COST_DAYS))
    ce_series = cost_data.get_daily_cost(clamped)
    meter_map = meters.list_meters()
    meter_series = meter_daily_series(meter_map, clamped)
    daily = merge_series(ce_series, meter_series) if ce_series else meter_series
    return {
        'days': daily,
        'totals': compute_totals(daily),
        'per_warehouse': _warehouse_cost_rows(meter_map, clamped),
        'projection': projection(daily),
        'source': 'cost-explorer' if ce_series else 'meters',
    }
