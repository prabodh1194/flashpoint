"""DynamoDB-backed warehouse store — single source of truth for warehouse state."""

import time
from decimal import Decimal

from boto3.dynamodb.conditions import Attr
from botocore.exceptions import ClientError

from domain.models import pick
from infrastructure.ddb_codec import build_status_update, from_ddb, to_ddb, warehouses_table


def put_warehouse(name: str, item: dict) -> None:
    """Write or overwrite a warehouse record in DynamoDB."""
    record = {'name': name, 'updated_at': Decimal(str(time.time()))}
    record.update(to_ddb(item))
    warehouses_table().put_item(Item=record)


def put_warehouse_if_absent(name: str, item: dict) -> bool:
    """Atomically claim a warehouse name; False if a record already exists."""
    record = {'name': name, 'updated_at': Decimal(str(time.time()))}
    record.update(to_ddb(item))
    try:
        warehouses_table().put_item(
            Item=record,
            ConditionExpression='attribute_not_exists(#name)',
            ExpressionAttributeNames={'#name': 'name'},
        )
        return True
    except ClientError as exc:
        if exc.response['Error']['Code'] == 'ConditionalCheckFailedException':
            return False
        raise


def update_warehouse_status(name: str, status: str, **extra) -> None:
    """Update status and extra fields without overwriting the whole record."""
    upd = build_status_update(status, extra)
    warehouses_table().update_item(
        Key={'name': name},
        UpdateExpression=upd.expression,
        ExpressionAttributeNames=upd.names,
        ExpressionAttributeValues=upd.values,
    )


def delete_warehouse(name: str) -> None:
    """Remove a warehouse record from DynamoDB permanently."""
    warehouses_table().delete_item(Key={'name': name})


def get_warehouse(name: str) -> dict:
    """Return the warehouse record dict, or {} when not found."""
    resp = warehouses_table().get_item(Key={'name': name})
    item = pick(resp, 'Item', None)
    return from_ddb(item) if item else {}


def list_warehouses() -> list[dict]:
    resp = warehouses_table().scan()
    return [from_ddb(item) for item in pick(resp, 'Items', [])]


def count_running_warehouses() -> int:
    """Return the number of warehouses with status = 'running'."""
    resp = warehouses_table().scan(FilterExpression=Attr('status').eq('running'), Select='COUNT')
    return pick(resp, 'Count', 0)
