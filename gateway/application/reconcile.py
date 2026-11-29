"""Startup reconciliation, idle-warehouse reaping, and Spark budget enforcement."""

import asyncio
import logging
import time

from application import budget, meters
from application.warehouse_lifecycle import stop_and_suspend_record
from domain.models import pick
from infrastructure import ecs_tasks, store_warehouses

log = logging.getLogger(__name__)

REAPER_INTERVAL_S = 60
BUDGET_INTERVAL_S = 60


def _collect_db_arns(db_warehouses: list[dict]) -> set[str]:
    arns: set[str] = set()
    for record in db_warehouses:
        task_arn = pick(record, 'task_arn', '')
        if task_arn:
            arns.add(task_arn)
        arns.update(pick(record, 'executor_arns', []) or [])
    return arns


def _live_ecs_arns(cluster: str) -> set[str]:
    live: set[str] = set()
    try:
        paginator = ecs_tasks.ecs.get_paginator('list_tasks')
        for page in paginator.paginate(cluster=cluster, desiredStatus='RUNNING'):
            live.update(pick(page, 'taskArns', []))
    except Exception as exc:  # code-guard: keep
        log.error('Could not list ECS tasks during reconcile: %s', exc)
    return live


def _reconcile_warehouse(record: dict, live_arns: set[str]) -> None:
    wid = record['name']
    if pick(record, 'status', 'running') == 'suspended':
        return
    task_arn = pick(record, 'task_arn', '')
    if task_arn and task_arn in live_arns:
        log.info('Reconciled warehouse %s (driver live)', wid)
        return
    log.warning('Warehouse %s driver gone — suspending', wid)
    execs = pick(record, 'executor_arns', []) or []
    ecs_tasks.stop_task_arns([a for a in execs if a in live_arns], reason='orphan-executor')
    store_warehouses.update_warehouse_status(
        wid, 'suspended', task_arn=None, executor_arns=[], task_ip=None
    )


def _run_reconcile(cluster: str) -> None:
    db_warehouses = store_warehouses.list_warehouses()
    db_arns = _collect_db_arns(db_warehouses)
    live_arns = _live_ecs_arns(cluster)
    for record in db_warehouses:
        _reconcile_warehouse(record, live_arns)
    ecs_tasks.stop_task_arns([a for a in live_arns if a not in db_arns], reason='orphan-cleanup')


def reconcile(cluster: str) -> None:
    """Reconcile DynamoDB warehouse records with running ECS tasks on startup."""
    try:
        _run_reconcile(cluster)
    except Exception as exc:  # code-guard: keep
        log.error('Reconcile failed: %s', exc)


def reap_reason(record: dict, now: float, ttl_s: int) -> str:
    """Return why a running warehouse should be stopped, or '' to keep it."""
    deadline = pick(record, 'session_deadline', 0.0)
    if deadline and now > deadline:
        return 'session deadline'
    created_at = float(pick(record, 'created_at', now))
    if now - created_at > ttl_s:
        return 'idle TTL'
    return ''


def _reap_or_heartbeat(record: dict, now: float, ttl_s: int) -> None:
    if pick(record, 'status', '') != 'running':
        return
    wid = record['name']
    reason = reap_reason(record, now, ttl_s)
    if not reason:
        if meters.accrue_session(record) > 0:
            store_warehouses.update_warehouse_status(wid, 'running', last_metered_at=time.time())
        return
    log.warning('Reaping warehouse %s (%s)', wid, reason)
    stop_and_suspend_record(record)


async def reap_idle_warehouses(warehouse_ttl_s: int) -> None:
    """Background loop — accrues meter heartbeats and stops warehouses exceeding TTL."""
    while True:
        await asyncio.sleep(REAPER_INTERVAL_S)
        now = time.time()
        try:
            warehouses = store_warehouses.list_warehouses()
        except Exception as exc:  # code-guard: keep
            log.error('Could not list warehouses for reaping: %s', exc)
            continue
        for record in warehouses:
            _reap_or_heartbeat(record, now, warehouse_ttl_s)


def enforce_budget() -> int:
    """Suspend every running warehouse once the Spark budget is exhausted."""
    if budget.can_launch():
        return 0
    budget.enable_kill_switch()
    spent = budget.month_spend_usd()
    running = [r for r in store_warehouses.list_warehouses() if pick(r, 'status', '') == 'running']
    for record in running:
        log.warning('Budget guard: stopping %s (month spend $%.2f)', record['name'], spent)
        stop_and_suspend_record(record)
    return len(running)


async def guard_budget() -> None:
    """Background loop — enforce the Spark spending ceiling every 60s."""
    while True:
        await asyncio.sleep(BUDGET_INTERVAL_S)
        try:
            enforce_budget()
        except Exception as exc:  # code-guard: keep
            log.error('Budget guard failed: %s', exc)
