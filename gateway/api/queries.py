"""Warehouse query routes — sync query, async submit, and cancel."""

import threading
import time

from fastapi import APIRouter, Header, HTTPException

from api import plans
from application import query_runner, warehouse_lifecycle
from application.acl import permissions
from config import QUERY_RESULT_TTL_DAYS
from domain.models import (
    MirrorResponse,
    MirrorUpsertRequest,
    OffloadPlanRequest,
    OffloadPlanResponse,
    OptimizeResponse,
    QueryRequest,
    QueryResponse,
    pick,
)
from domain.state import (
    WRITE_ROLES,
    QueryStatus,
    assert_sql_allowed,
    assert_tenant_owner,
    assert_tenant_role,
)
from infrastructure import spark_client, store_queries, store_warehouses
from planner import fdn_service

router = APIRouter(prefix='/warehouses', tags=['queries'])
SECONDS_PER_DAY = 86400


@router.post('/{name}/query', response_model=QueryResponse)
def run_query(
    name: str,
    req: QueryRequest,
    x_flashpoint_tenant: str = Header(default='default'),
    x_flashpoint_role: str = Header(default='admin'),
    x_flashpoint_user: str = Header(default=''),
):
    assert_sql_allowed(req.sql, x_flashpoint_role)
    permissions.assert_tenant_path(req.sql, x_flashpoint_tenant, x_flashpoint_role)
    permissions.assert_table_access(
        x_flashpoint_user or x_flashpoint_tenant, x_flashpoint_role, req.sql
    )
    record = warehouse_lifecycle.require_running_warehouse(name)
    assert_tenant_owner(record, x_flashpoint_tenant, x_flashpoint_role)
    return plans.execute_sync_with_plan(name, record, req.sql)


def _cached_async_response(qid: str, existing: dict) -> dict:
    status = pick(existing, 'status', '')
    if status == QueryStatus.DONE:
        return {
            'query_id': qid,
            'status': QueryStatus.DONE,
            'row_count': pick(existing, 'row_count', None),
            'duration_ms': pick(existing, 'duration_ms', None),
        }
    if status in (QueryStatus.QUEUED, QueryStatus.RUNNING):
        return {'query_id': qid, 'status': status}
    return {}


def _enqueue_async_query(qid: str, name: str, sql: str, owner: str = 'default') -> dict:
    ttl = int(time.time()) + QUERY_RESULT_TTL_DAYS * SECONDS_PER_DAY
    record = {
        'warehouse_name': name,
        'owner': owner.strip() or 'default',
        'sql': sql,
        'status': QueryStatus.QUEUED,
        'submitted_at': time.time(),
        'ttl': ttl,
    }
    store_queries.put_query_record(qid, record)
    threading.Thread(
        target=query_runner.run_async_query, args=(qid, name, sql), daemon=True
    ).start()
    return {'query_id': qid, 'status': QueryStatus.QUEUED}


@router.post('/{name}/query/async')
def run_query_async(
    name: str,
    req: QueryRequest,
    x_flashpoint_tenant: str = Header(default='default'),
    x_flashpoint_role: str = Header(default='admin'),
    x_flashpoint_user: str = Header(default=''),
):
    assert_sql_allowed(req.sql, x_flashpoint_role)
    permissions.assert_tenant_path(req.sql, x_flashpoint_tenant, x_flashpoint_role)
    permissions.assert_table_access(
        x_flashpoint_user or x_flashpoint_tenant, x_flashpoint_role, req.sql
    )
    record = warehouse_lifecycle.require_running_warehouse(name)
    assert_tenant_owner(record, x_flashpoint_tenant, x_flashpoint_role)
    qid = query_runner.query_id(req.sql, name)
    existing = store_queries.get_query_record(qid)
    cached = _cached_async_response(qid, existing) if existing else {}
    if cached:
        return cached
    return _enqueue_async_query(qid, name, req.sql, x_flashpoint_tenant)


@router.post('/{name}/query/optimize', response_model=OptimizeResponse)
def optimize_query(
    name: str,
    req: QueryRequest,
    x_flashpoint_tenant: str = Header(default='default'),
    x_flashpoint_role: str = Header(default='admin'),
):
    assert_tenant_role(x_flashpoint_role, WRITE_ROLES)
    permissions.assert_table_access(x_flashpoint_tenant, x_flashpoint_role, req.sql)
    record = warehouse_lifecycle.require_running_warehouse(name)
    assert_tenant_owner(record, x_flashpoint_tenant, x_flashpoint_role)
    return plans.optimize_sync_query(name, record, req.sql)


@router.api_route('/{name}/plans', methods=['GET'])
def get_warehouse_plans(
    name: str,
    x_flashpoint_tenant: str = Header(default='default'),
    x_flashpoint_role: str = Header(default='admin'),
):
    record = warehouse_lifecycle.require_warehouse(name)
    assert_tenant_owner(record, x_flashpoint_tenant, x_flashpoint_role)
    return {'plans': store_queries.list_plans(name)}


@router.delete('/{name}/plans/{qid}')
def remove_plan(
    name: str,
    qid: str,
    x_flashpoint_tenant: str = Header(default='default'),
    x_flashpoint_role: str = Header(default='admin'),
):
    assert_tenant_role(x_flashpoint_role, WRITE_ROLES)
    record = warehouse_lifecycle.require_warehouse(name)
    assert_tenant_owner(record, x_flashpoint_tenant, x_flashpoint_role)
    store_queries.delete_plan(qid)
    return {'status': 'deleted', 'query_id': qid}


@router.post('/{name}/query/cancel')
def cancel_query(
    name: str,
    qid: str = '',
    x_flashpoint_tenant: str = Header(default='default'),
    x_flashpoint_role: str = Header(default='admin'),
):
    assert_tenant_role(x_flashpoint_role, WRITE_ROLES)
    record = store_warehouses.get_warehouse(name)
    if not record:
        raise HTTPException(status_code=404, detail='warehouse not found')
    assert_tenant_owner(record, x_flashpoint_tenant, x_flashpoint_role)
    spark_client.interrupt(name, qid)
    if qid:
        store_queries.update_query_status(qid, QueryStatus.CANCELLED)
    return {'status': 'cancelled'}


@router.post('/{name}/offload/mirrors', response_model=MirrorResponse)
def register_offload_mirror(
    name: str,
    req: MirrorUpsertRequest,
    x_flashpoint_tenant: str = Header(default='default'),
    x_flashpoint_role: str = Header(default='admin'),
):
    assert_tenant_role(x_flashpoint_role, WRITE_ROLES)
    record = warehouse_lifecycle.require_warehouse(name)
    assert_tenant_owner(record, x_flashpoint_tenant, x_flashpoint_role)
    return fdn_service.upsert_mirror(x_flashpoint_tenant, req)


@router.post('/{name}/offload/plan', response_model=OffloadPlanResponse)
def plan_offload_route(
    name: str,
    req: OffloadPlanRequest,
    x_flashpoint_tenant: str = Header(default='default'),
    x_flashpoint_role: str = Header(default='admin'),
):
    record = warehouse_lifecycle.require_warehouse(name)
    assert_tenant_owner(record, x_flashpoint_tenant, x_flashpoint_role)
    return fdn_service.plan_offload(x_flashpoint_tenant, req)
