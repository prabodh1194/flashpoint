"""Cost Center AWS data access — tagged inventory, EC2/ECS, and Cost Explorer."""

import datetime
import logging
import time
from dataclasses import dataclass

import boto3

from config import CLUSTER, REGION
from domain.models import MonthlyEstimate, pick

log = logging.getLogger(__name__)

PROJECT_TAG = 'flashpoint'
_INSTANCE_RATE = {'t4g.nano': 0.0042, 't4g.micro': 0.0084, 't4g.small': 0.0168}
_EBS_GB_MO = 0.08
_HOURS_PER_MONTH = 730
_COST_TTL_SECONDS = 300
_USD_ROUND_DIGITS = 4
_MONTHLY_ROUND_DIGITS = 2

_taggings = boto3.client('resourcegroupstaggingapi', region_name=REGION)
_ecs = boto3.client('ecs', region_name=REGION)
_ec2 = boto3.client('ec2', region_name=REGION)
_ce = boto3.client('ce', region_name=REGION)


@dataclass(frozen=True, kw_only=True)
class CostCacheEntry:
    fetched_at: float
    series: list[dict]


_cost_cache: dict[int, CostCacheEntry] = {}


def _tagged_item_row(item: dict) -> dict:
    tags = {t['Key']: t['Value'] for t in pick(item, 'Tags', [])}
    return {'arn': item['ResourceARN'], 'tags': tags}


def list_tagged_resources() -> list[dict]:
    """Return all AWS resources carrying the Project tag as {arn, tags}."""
    out: list[dict] = []
    paginator = _taggings.get_paginator('get_resources')
    for page in paginator.paginate(TagFilters=[{'Key': 'Project', 'Values': [PROJECT_TAG]}]):
        out.extend(_tagged_item_row(item) for item in pick(page, 'ResourceTagMappingList', []))
    return out


def list_running_tasks() -> list[dict]:
    """Return running Fargate tasks in the cluster with role and start time."""
    listed = _ecs.list_tasks(cluster=CLUSTER, desiredStatus='RUNNING')
    arns = pick(listed, 'taskArns', [])
    if not arns:
        return []
    described = _ecs.describe_tasks(cluster=CLUSTER, tasks=arns)
    return [
        {
            'arn': task['taskArn'],
            'role': task['containers'][0]['name'] if pick(task, 'containers', []) else '',
            'capacity': pick(task, 'capacityProviderName', ''),
            'started_at': pick(task, 'startedAt', None),
            'cpu': pick(task, 'cpu', ''),
            'memory': pick(task, 'memory', ''),
        }
        for task in pick(described, 'tasks', [])
    ]


def _instance_row(inst: dict) -> dict:
    return {
        'id': inst['InstanceId'],
        'type': inst['InstanceType'],
        'state': inst['State']['Name'],
        'launch_time': pick(inst, 'LaunchTime', None),
        'tags': {t['Key']: t['Value'] for t in pick(inst, 'Tags', [])},
    }


def list_instances() -> list[dict]:
    resp = _ec2.describe_instances(Filters=[{'Name': 'tag:Project', 'Values': [PROJECT_TAG]}])
    out: list[dict] = []
    for res in pick(resp, 'Reservations', []):
        out.extend(_instance_row(inst) for inst in res['Instances'])
    return out


def list_volumes() -> list[dict]:
    resp = _ec2.describe_volumes(Filters=[{'Name': 'tag:Project', 'Values': [PROJECT_TAG]}])
    return [
        {'id': v['VolumeId'], 'state': v['State'], 'size_gb': v['Size'], 'type': v['VolumeType']}
        for v in pick(resp, 'Volumes', [])
    ]


def _query_cost_explorer(days: int) -> list[dict]:
    today = datetime.date.today()
    start = (today - datetime.timedelta(days=days)).strftime('%Y-%m-%d')
    end = (today + datetime.timedelta(days=1)).strftime('%Y-%m-%d')
    resp = _ce.get_cost_and_usage(
        TimePeriod={'Start': start, 'End': end},
        Granularity='DAILY',
        Metrics=['UnblendedCost'],
        Filter={'Tags': {'Key': 'Project', 'Values': [PROJECT_TAG]}},
    )
    rows: list[dict] = []
    for day in pick(resp, 'ResultsByTime', []):
        if 'TimePeriod' in day and 'Start' in day['TimePeriod']:
            amt = round(float(day['Total']['UnblendedCost']['Amount']), _USD_ROUND_DIGITS)
            rows.append({'date': day['TimePeriod']['Start'], 'total_usd': amt})
    return rows


def _fetch_daily_cost(days: int) -> list[dict]:
    try:
        return _query_cost_explorer(days)
    except Exception as exc:  # code-guard: keep
        log.warning('Cost Explorer unavailable, falling back to meters: %s', exc)
        return []


def get_daily_cost(days: int) -> list[dict]:
    """Return Cost Explorer daily series, cached for 5m, or [] when unavailable."""
    if days in _cost_cache:
        cached = _cost_cache[days]
        if time.monotonic() - cached.fetched_at < _COST_TTL_SECONDS:
            return cached.series
    series = _fetch_daily_cost(days)
    _cost_cache[days] = CostCacheEntry(fetched_at=time.monotonic(), series=series)
    return series


def monthly_estimate(kind: str, instance_type: str = '', size_gb: int = 0) -> MonthlyEstimate:
    """Estimate monthly USD cost for EC2 or EBS; returns known=False otherwise."""
    if kind == 'ec2' and instance_type in _INSTANCE_RATE:
        return MonthlyEstimate(
            known=True,
            amount=round(_INSTANCE_RATE[instance_type] * _HOURS_PER_MONTH, _MONTHLY_ROUND_DIGITS),
        )
    if kind == 'ebs':
        return MonthlyEstimate(
            known=True, amount=round(size_gb * _EBS_GB_MO, _MONTHLY_ROUND_DIGITS)
        )
    return MonthlyEstimate(known=False)
