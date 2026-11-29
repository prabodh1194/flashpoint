"""Meter writer — compute-second and cost accounting into DynamoDB."""

import time
from decimal import Decimal

from config import REAL_HOURLY_RATE
from domain.models import pick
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
