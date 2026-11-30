"""Warehouse provisioning, resume, and resize orchestration."""

import logging
import time

from fastapi import HTTPException

import config
from application import budget
from application.warehouse_lifecycle import require_warehouse, warehouse_response
from domain.models import LaunchResult, WarehouseResponse
from infrastructure import ecs_tasks, store_warehouses

log = logging.getLogger(__name__)
SPARK_MASTER_PORT = 7077


def _claim_warehouse(name: str, size: str, executor_count: int, owner: str = 'default') -> None:
    now = time.time()
    record: dict = {
        'status': 'provisioning',
        'size': size,
        'executor_count': executor_count,
        'owner': owner.strip() or 'default',
        'created_at': now,
        'session_started_at': now,
        'last_metered_at': now,
    }
    if config.TRYIT_MODE:
        record['session_deadline'] = now + config.SESSION_MAX_S
    if not store_warehouses.put_warehouse_if_absent(name, record):
        raise HTTPException(status_code=409, detail=f'warehouse {name!r} already exists')


def _launch_or_rollback(name: str, executor_count: int) -> LaunchResult:
    try:
        return ecs_tasks.launch_driver_with_executors(name, executor_count, config.GRPC_PORT)
    except Exception as exc:
        log.error('Launch of warehouse %s failed — rolling back', name, exc_info=True)
        ecs_tasks.stop_orphan_tasks(name)
        store_warehouses.delete_warehouse(name)
        raise HTTPException(status_code=500, detail='failed to launch warehouse tasks') from exc


def _validate_create(requested_size: str) -> str:
    if requested_size not in config.SIZES:
        raise HTTPException(status_code=400, detail=f'unknown size {requested_size!r}')
    if store_warehouses.count_running_warehouses() >= config.MAX_WAREHOUSES:
        raise HTTPException(
            status_code=429, detail=f'warehouse cap reached ({config.MAX_WAREHOUSES} max)'
        )
    if not budget.can_launch():
        raise HTTPException(status_code=429, detail='spark budget exhausted for this month')
    return 'XS' if config.TRYIT_MODE else requested_size


def _running_response(
    name: str, size: str, count: int, launched: LaunchResult, owner: str = 'default'
) -> WarehouseResponse:
    return WarehouseResponse(
        name=name,
        task_arn=launched.task_arn,
        endpoint=launched.endpoint,
        status='running',
        size=size,
        executor_count=count,
        owner=owner,
    )


def create_warehouse(name: str, requested_size: str, owner: str = 'default') -> WarehouseResponse:
    size = _validate_create(requested_size)
    count = config.SIZES[size]
    clean_owner = owner.strip() or 'default'
    _claim_warehouse(name, size, count, clean_owner)
    launched = _launch_or_rollback(name, count)
    store_warehouses.update_warehouse_status(
        name,
        'running',
        task_arn=launched.task_arn,
        executor_arns=launched.executor_arns,
        task_ip=launched.task_ip,
        endpoint=launched.endpoint,
    )
    return _running_response(name, size, count, launched, clean_owner)


def _launch_and_record_resumed(record: dict, name: str) -> WarehouseResponse:
    if not budget.can_launch():
        raise HTTPException(status_code=429, detail='spark budget exhausted for this month')
    size = 'XS' if config.TRYIT_MODE else record['size']
    count = config.SIZES[size]
    launched = ecs_tasks.launch_driver_with_executors(name, count, config.GRPC_PORT)
    now = time.time()
    fields = {
        **vars(launched),
        'executor_count': count,
        'session_started_at': now,
        'last_metered_at': now,
    }
    if config.TRYIT_MODE:
        fields['session_deadline'] = now + config.SESSION_MAX_S
    store_warehouses.update_warehouse_status(name, 'running', **fields)
    return _running_response(name, size, count, launched)


def resume_warehouse(name: str) -> WarehouseResponse:
    record = require_warehouse(name)
    if record['status'] == 'running':
        return warehouse_response(record, 'running')
    return _launch_and_record_resumed(record, name)


def _scale_executors(name: str, record: dict, new_count: int) -> list[str]:
    current_count = record['executor_count']
    executor_arns: list[str] = list(record['executor_arns'])
    master_url = f'spark://{record["task_ip"]}:{SPARK_MASTER_PORT}'
    if new_count > current_count:
        delta = new_count - current_count
        executor_arns.extend(ecs_tasks.run_executor_tasks(master_url, delta, name))
        log.info('Scaled warehouse %s up: +%d executors (Spot)', name, delta)
    elif new_count < current_count:
        delta = current_count - new_count
        ecs_tasks.stop_task_arns(executor_arns[-delta:])
        executor_arns = executor_arns[:-delta]
        log.info('Scaled warehouse %s down: -%d executors', name, delta)
    return executor_arns


def resize_warehouse(name: str, new_size: str) -> WarehouseResponse:
    if config.TRYIT_MODE:
        raise HTTPException(status_code=400, detail='resize is disabled in try-it mode')
    if new_size not in config.SIZES:
        raise HTTPException(status_code=400, detail=f'unknown size {new_size!r}')
    record = require_warehouse(name)
    if record['status'] != 'running':
        raise HTTPException(status_code=409, detail='warehouse is not running')
    new_count = config.SIZES[new_size]
    arns = _scale_executors(name, record, new_count)
    store_warehouses.update_warehouse_status(
        name, 'running', size=new_size, executor_count=new_count, executor_arns=arns
    )
    updated = {**record, 'size': new_size, 'executor_count': new_count}
    return warehouse_response(updated, 'running')
