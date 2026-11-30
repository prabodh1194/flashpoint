"""DynamoDB Decimal conversion, table accessors, and update expression builders."""

import time
from dataclasses import dataclass
from decimal import Decimal

import boto3

from config import METERS_TABLE, PLANS_TABLE, QUERIES_TABLE, WAREHOUSES_TABLE

dynamodb = boto3.resource('dynamodb')


@dataclass(frozen=True, kw_only=True)
class StatusUpdateExpr:
    expression: str
    names: dict[str, str]
    values: dict[str, object]


def warehouses_table():
    return dynamodb.Table(WAREHOUSES_TABLE)


def queries_table():
    return dynamodb.Table(QUERIES_TABLE)


def meters_table():
    return dynamodb.Table(METERS_TABLE)


def plans_table():
    return dynamodb.Table(PLANS_TABLE)


def to_ddb(value):
    if isinstance(value, float):
        return Decimal(str(value))
    if isinstance(value, list):
        return [to_ddb(item) for item in value]
    if isinstance(value, dict):
        return {k: to_ddb(v) for k, v in value.items()}
    return value


def from_ddb(value):
    if isinstance(value, Decimal):
        num = float(value)
        return int(num) if num == int(num) else num
    if isinstance(value, list):
        return [from_ddb(item) for item in value]
    if isinstance(value, dict):
        return {k: from_ddb(v) for k, v in value.items()}
    return value


def build_status_update(status: str, extra: dict) -> StatusUpdateExpr:
    parts = ['#st = :status', 'updated_at = :ts', *(f'#{k} = :{k}' for k in extra)]
    names = {'#st': 'status', **{f'#{k}': k for k in extra}}
    values: dict[str, object] = {
        ':status': status,
        ':ts': Decimal(str(time.time())),
        **{f':{k}': to_ddb(v) for k, v in extra.items()},
    }
    return StatusUpdateExpr(expression='SET ' + ', '.join(parts), names=names, values=values)
