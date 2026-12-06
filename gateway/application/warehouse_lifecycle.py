"""Shared warehouse guards, response builders, suspend, and delete operations."""

import logging

from fastapi import HTTPException

from application import meters
from domain.catalog.stats import summarize_preview_stats
from domain.models import WarehouseResponse, pick
from domain.state import IDENT_RE, collect_spark_catalog
from infrastructure import ecs_tasks, spark_client, store_warehouses

log = logging.getLogger(__name__)
_MAX_PREVIEW_ROWS = 100


def warehouse_response(record: dict, status: str) -> WarehouseResponse:
    return WarehouseResponse(
        name=record['name'],
        task_arn=pick(record, 'task_arn', None) or None,
        endpoint=pick(record, 'endpoint', None),
        status=status,
        size=record['size'],
        executor_count=record['executor_count'],
        owner=str(pick(record, 'owner', 'default')),
    )


def live_status(record: dict) -> str:
    task_arn = pick(record, 'task_arn', '')
    if task_arn and ecs_tasks.is_running(task_arn):
        return 'running'
    return pick(record, 'status', 'suspended')


def require_warehouse(name: str) -> dict:
    record = store_warehouses.get_warehouse(name)
    if not record:
        raise HTTPException(status_code=404, detail='warehouse not found')
    return record


def require_running_warehouse(name: str) -> dict:
    record = require_warehouse(name)
    if record['status'] != 'running' or not ecs_tasks.is_running(record['task_arn']):
        raise HTTPException(status_code=409, detail='warehouse not running')
    return record


def stop_and_suspend_record(record: dict) -> None:
    """Drop Spark client, accrue final meter window, stop ECS tasks, and mark suspended."""
    wid = record['name']
    spark_client.drop(wid)
    meters.accrue_session(record)
    ecs_tasks.stop_tasks(record)
    store_warehouses.update_warehouse_status(
        wid, 'suspended', task_arn=None, executor_arns=[], task_ip=None
    )


def suspend_warehouse(name: str) -> dict:
    record = require_warehouse(name)
    if record['status'] == 'suspended':
        return {'status': 'suspended'}
    stop_and_suspend_record(record)
    log.info('Suspended warehouse %s', name)
    return {'status': 'suspended'}


def delete_warehouse(name: str) -> None:
    record = require_warehouse(name)
    spark_client.drop(name)
    if pick(record, 'status', '') != 'suspended':
        meters.accrue_session(record)
    ecs_tasks.stop_tasks(record)
    store_warehouses.delete_warehouse(name)
    log.info(
        'Deleted warehouse %s (driver + %d executors stopped)', name, len(record['executor_arns'])
    )


def list_catalog(record: dict) -> dict:
    """Inspect live Spark/Iceberg namespaces, tables, and column schemas over Spark Connect."""
    spark = spark_client.get_session(record['endpoint'], record['name'])
    return {'databases': collect_spark_catalog(spark)}


def preview_table(record: dict, database: str, table: str, limit: int) -> dict:
    """Return bounded sample rows, total row count, and column sparkbar stats."""
    if not IDENT_RE.match(database) or not IDENT_RE.match(table):
        raise HTTPException(status_code=400, detail='invalid database or table identifier')
    spark = spark_client.get_session(record['endpoint'], record['name'])
    capped = max(1, min(limit, _MAX_PREVIEW_ROWS))
    ref = table if database == 'temp' else f'{database}.{table}'
    rel = spark.table(ref)
    total_rows = int(rel.count())
    cols = list(rel.columns)
    rows = [[str(v) for v in row] for row in rel.limit(capped).collect()]
    return {
        'columns': cols,
        'rows': rows,
        'total_rows': total_rows,
        'stats': summarize_preview_stats(cols, rows),
    }
