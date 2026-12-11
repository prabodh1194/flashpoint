"""DynamoDB-backed async query record store."""

import time
from decimal import Decimal

from domain.models import pick
from infrastructure.ddb_codec import (
    build_status_update,
    from_ddb,
    plans_table,
    queries_table,
    to_ddb,
)


def put_query_record(qid: str, record: dict) -> None:
    item = {'qid': qid, 'updated_at': Decimal(str(time.time()))}
    item.update(to_ddb(record))
    queries_table().put_item(Item=item)


def get_query_record(qid: str) -> dict:
    """Return the query record dict, or {} when not found."""
    resp = queries_table().get_item(Key={'qid': qid})
    item = pick(resp, 'Item', None)
    return from_ddb(item) if item else {}


def update_query_status(qid: str, status: str, **extra) -> None:
    upd = build_status_update(status, extra)
    queries_table().update_item(
        Key={'qid': qid},
        UpdateExpression=upd.expression,
        ExpressionAttributeNames=upd.names,
        ExpressionAttributeValues=upd.values,
    )


def list_query_records() -> list[dict]:
    resp = queries_table().scan()
    return [from_ddb(item) for item in pick(resp, 'Items', [])]


def put_plan(qid: str, record: dict) -> None:
    """Persist or update a verified bespoke optimization plan keyed by query ID."""
    item = {'qid': qid, 'updated_at': Decimal(str(time.time()))}
    item.update(to_ddb(record))
    plans_table().put_item(Item=item)


def get_plan(qid: str) -> dict:
    """Return the pinned plan dict for a query ID, or {} when absent."""
    resp = plans_table().get_item(Key={'qid': qid})
    item = pick(resp, 'Item', None)
    return from_ddb(item) if item else {}


def update_plan_status(qid: str, status: str, **extra) -> None:
    upd = build_status_update(status, extra)
    plans_table().update_item(
        Key={'qid': qid},
        UpdateExpression=upd.expression,
        ExpressionAttributeNames=upd.names,
        ExpressionAttributeValues=upd.values,
    )


def list_all_plan_items() -> list[dict]:
    """Return every raw item in the plans DynamoDB table (plans + FDN mirrors)."""
    resp = plans_table().scan()
    return [from_ddb(item) for item in pick(resp, 'Items', [])]


def list_plans(warehouse_name: str = '') -> list[dict]:
    items = [
        item for item in list_all_plan_items()
        if not str(pick(item, 'qid', '')).startswith('mirror#')
    ]
    if not warehouse_name:
        return items
    return [item for item in items if pick(item, 'warehouse_name', '') == warehouse_name]


def delete_plan(qid: str) -> None:
    plans_table().delete_item(Key={'qid': qid})
