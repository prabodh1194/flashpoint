"""Warehouse CRUD, live Spark/Iceberg catalog routes, and tenant RBAC checks."""

from fastapi import APIRouter, Header, HTTPException

from application import warehouse_lifecycle, warehouse_ops
from application.acl import permissions
from domain.models import (
    CatalogPreviewRequest,
    CreateWarehouseRequest,
    ResizeRequest,
    WarehouseResponse,
    pick,
)
from domain.state import WRITE_ROLES, assert_tenant_owner, assert_tenant_role
from infrastructure import store_warehouses

router = APIRouter(prefix='/warehouses', tags=['warehouses'])


@router.post('', response_model=WarehouseResponse, status_code=201)
def create_warehouse(
    req: CreateWarehouseRequest,
    x_flashpoint_tenant: str = Header(default='default'),
    x_flashpoint_role: str = Header(default='admin'),
):
    assert_tenant_role(x_flashpoint_role, WRITE_ROLES)
    return warehouse_ops.create_warehouse(req.name, req.size, x_flashpoint_tenant)


@router.api_route('/{name}', methods=['GET'], response_model=WarehouseResponse)
def get_warehouse(
    name: str,
    x_flashpoint_tenant: str = Header(default='default'),
    x_flashpoint_role: str = Header(default='admin'),
):
    record = store_warehouses.get_warehouse(name)
    if not record:
        raise HTTPException(status_code=404, detail='warehouse not found')
    assert_tenant_owner(record, x_flashpoint_tenant, x_flashpoint_role)
    return warehouse_lifecycle.warehouse_response(record, warehouse_lifecycle.live_status(record))


@router.get('')
def list_warehouses_endpoint(
    x_flashpoint_tenant: str = Header(default='default'),
    x_flashpoint_role: str = Header(default='admin'),
):
    role = x_flashpoint_role.strip().lower() or 'admin'
    tenant = x_flashpoint_tenant.strip() or 'default'
    items = [
        {
            'name': record['name'],
            'status': warehouse_lifecycle.live_status(record),
            'size': record['size'],
            'executor_count': record['executor_count'],
            'owner': pick(record, 'owner', 'default'),
        }
        for record in store_warehouses.list_warehouses()
        if tenant == 'default' or role == 'admin' or pick(record, 'owner', 'default') == tenant
    ]
    return {'warehouses': items, 'count': len(items)}


@router.delete('/{name}', status_code=204)
def delete_warehouse(
    name: str,
    x_flashpoint_tenant: str = Header(default='default'),
    x_flashpoint_role: str = Header(default='admin'),
):
    assert_tenant_role(x_flashpoint_role, WRITE_ROLES)
    record = warehouse_lifecycle.require_warehouse(name)
    assert_tenant_owner(record, x_flashpoint_tenant, x_flashpoint_role)
    warehouse_lifecycle.delete_warehouse(name)


@router.post('/{name}/suspend', status_code=200)
def suspend_warehouse(
    name: str,
    x_flashpoint_tenant: str = Header(default='default'),
    x_flashpoint_role: str = Header(default='admin'),
):
    assert_tenant_role(x_flashpoint_role, WRITE_ROLES)
    assert_tenant_owner(
        warehouse_lifecycle.require_warehouse(name), x_flashpoint_tenant, x_flashpoint_role
    )
    return warehouse_lifecycle.suspend_warehouse(name)


@router.post('/{name}/resume', status_code=200, response_model=WarehouseResponse)
def resume_warehouse(
    name: str,
    x_flashpoint_tenant: str = Header(default='default'),
    x_flashpoint_role: str = Header(default='admin'),
):
    assert_tenant_role(x_flashpoint_role, WRITE_ROLES)
    assert_tenant_owner(
        warehouse_lifecycle.require_warehouse(name), x_flashpoint_tenant, x_flashpoint_role
    )
    return warehouse_ops.resume_warehouse(name)


@router.post('/{name}/resize', status_code=200, response_model=WarehouseResponse)
def resize_warehouse(
    name: str,
    req: ResizeRequest,
    x_flashpoint_tenant: str = Header(default='default'),
    x_flashpoint_role: str = Header(default='admin'),
):
    assert_tenant_role(x_flashpoint_role, WRITE_ROLES)
    assert_tenant_owner(
        warehouse_lifecycle.require_warehouse(name), x_flashpoint_tenant, x_flashpoint_role
    )
    return warehouse_ops.resize_warehouse(name, req.size)


@router.api_route('/{name}/catalog', methods=['GET'])
def get_warehouse_catalog(
    name: str,
    x_flashpoint_tenant: str = Header(default='default'),
    x_flashpoint_role: str = Header(default='admin'),
):
    record = warehouse_lifecycle.require_running_warehouse(name)
    assert_tenant_owner(record, x_flashpoint_tenant, x_flashpoint_role)
    return warehouse_lifecycle.list_catalog(record)


@router.post('/{name}/catalog/preview')
def preview_catalog_table(
    name: str,
    req: CatalogPreviewRequest,
    x_flashpoint_tenant: str = Header(default='default'),
    x_flashpoint_role: str = Header(default='admin'),
    x_flashpoint_user: str = Header(default=''),
):
    record = warehouse_lifecycle.require_running_warehouse(name)
    assert_tenant_owner(record, x_flashpoint_tenant, x_flashpoint_role)
    permissions.assert_table_access(
        x_flashpoint_user or x_flashpoint_tenant,
        x_flashpoint_role,
        f'FROM {req.database}.{req.table}',
    )
    return warehouse_lifecycle.preview_table(record, req.database, req.table, req.limit)
