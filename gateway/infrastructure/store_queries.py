"""DynamoDB-backed async query record store."""

import time
from decimal import Decimal

from domain.models import pick
from infrastructure.ddb_codec import build_status_update, from_ddb, queries_table, to_ddb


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
