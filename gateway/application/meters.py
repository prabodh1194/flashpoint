"""Meter writer — compute-second and cost accounting into DynamoDB."""

import time
from decimal import Decimal

from config import REAL_HOURLY_RATE
from domain.models import pick, query_meter_row
from infrastructure.ddb_codec import meters_table

SECONDS_PER_HOUR = 3600


def day_key() -> str:
    local = time.localtime(time.time())
    return time.strftime('%Y-%m-%d', local)


def accrue(warehouse_name: str, seconds: float, cost_usd: float) -> None:
    """Atomically add compute seconds and USD cost to the current day's meter."""
    meters_table().update_item(
        Key={'pk': f'wh:{warehouse_name}', 'sk': f'day:{day_key()}'},
        UpdateExpression='ADD compute_seconds :s, cost_usd :c',
        ExpressionAttributeValues={
            ':s': Decimal(str(seconds)),
            ':c': Decimal(str(cost_usd)),
        },
    )


def accrue_session(record: dict, now: float = 0.0) -> float:
    """Bill elapsed compute seconds since last_metered_at or session_started_at."""
    checkpoint = float(
        pick(record, 'last_metered_at', 0.0) or pick(record, 'session_started_at', 0.0) or 0.0
    )
    if not checkpoint:
        return 0.0
    current = now if now > 0 else time.time()
    if current <= checkpoint:
        return 0.0
    seconds = current - checkpoint
    raw_size = pick(record, 'size', 'XS')
    size = raw_size if raw_size in REAL_HOURLY_RATE else 'XS'
    accrue(record['name'], seconds, seconds / SECONDS_PER_HOUR * REAL_HOURLY_RATE[size])
    return seconds


def accrue_query(
    warehouse_name: str, qid: str, compute_seconds: float, bytes_scanned: int, cost_usd: float
) -> None:
    """Persist per-query compute-seconds, bytes scanned, and cost; roll into daily total."""
    row = query_meter_row(warehouse_name, qid, compute_seconds, bytes_scanned, cost_usd)
    meters_table().put_item(
        Item={
            **row,
            'pk': f'qh:{warehouse_name}',
            'sk': f'q:{int(time.time() * 1000)}:{qid}',
            'compute_seconds': Decimal(str(row['compute_seconds'])),
            'cost_usd': Decimal(str(row['cost_usd'])),
        }
    )
    accrue(warehouse_name, compute_seconds, cost_usd)


def _query_meter_item(item: dict, warehouse_name: str) -> dict:
    pk = str(pick(item, 'pk', ''))
    if not pk.startswith('qh:'):
        return {}
    wh = pk[3:]
    if warehouse_name and wh != warehouse_name:
        return {}
    return {
        'qid': str(pick(item, 'qid', '')),
        'warehouse_name': wh,
        'day': str(pick(item, 'day', '')),
        'compute_seconds': float(pick(item, 'compute_seconds', 0.0)),
        'bytes_scanned': int(pick(item, 'bytes_scanned', 0)),
        'cost_usd': float(pick(item, 'cost_usd', 0.0)),
    }


def list_query_meters(warehouse_name: str = '') -> list[dict]:
    """Return persisted per-query metered records from DynamoDB."""
    items = pick(meters_table().scan(), 'Items', [])
    rows = [_query_meter_item(item, warehouse_name) for item in items]
    return [row for row in rows if row]


def _add_meter_item(out: dict[str, dict[str, dict]], item: dict) -> None:
    pk: str = item['pk']
    sk: str = item['sk']
    if not pk.startswith('wh:') or not sk.startswith('day:'):
        return
    sec = float(pick(item, 'compute_seconds', 0.0))
    cost = float(pick(item, 'cost_usd', 0.0))
    out.setdefault(pk[3:], {})[sk[4:]] = {'compute_seconds': sec, 'cost_usd': cost}


def list_meters() -> dict[str, dict[str, dict]]:
    """Return all meter entries as {warehouse: {day: {compute_seconds, cost_usd}}}."""
    resp = meters_table().scan()
    out: dict[str, dict[str, dict]] = {}
    for item in pick(resp, 'Items', []):
        _add_meter_item(out, item)
    return out
