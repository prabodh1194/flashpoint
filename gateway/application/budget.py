"""Gateway-side Spark spend guard — month rollup and durable kill switch."""

import time
from decimal import Decimal

from application import meters
from config import SPARK_BUDGET_MARGIN_USD, SPARK_BUDGET_USD
from domain.models import pick
from infrastructure.ddb_codec import meters_table

_KILL_SWITCH_KEY = {'pk': 'budget', 'sk': 'state'}


def month_spend_usd(now: float = 0.0) -> float:
    """Sum cost_usd over the current calendar month across all warehouses."""
    ts = now if now > 0 else time.time()
    month = time.strftime('%Y-%m', time.localtime(ts))
    total = 0.0
    for per_day in meters.list_meters().values():
        for day, entry in per_day.items():
            if day.startswith(f'{month}-'):
                total += float(pick(entry, 'cost_usd', 0.0))
    return total


def kill_switch() -> bool:
    resp = meters_table().get_item(Key=_KILL_SWITCH_KEY)
    item = pick(resp, 'Item', None)
    if not isinstance(item, dict) or 'kill_switch' not in item:
        return False
    return bool(item['kill_switch'])


def enable_kill_switch() -> None:
    meters_table().update_item(
        Key=_KILL_SWITCH_KEY,
        UpdateExpression='SET kill_switch = :v, updated_at = :t',
        ExpressionAttributeValues={':v': True, ':t': Decimal(str(time.time()))},
    )


def can_launch() -> bool:
    """Return False once the kill switch is on or the month hits the Spark ceiling."""
    if kill_switch():
        return False
    return month_spend_usd() < SPARK_BUDGET_USD - SPARK_BUDGET_MARGIN_USD
