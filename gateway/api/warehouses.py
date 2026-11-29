"""Warehouse CRUD routes — create, get, list, delete, suspend, resume, resize."""

from fastapi import APIRouter, HTTPException

from application import warehouse_lifecycle, warehouse_ops
from domain.models import CreateWarehouseRequest, ResizeRequest, WarehouseResponse
from infrastructure import store_warehouses

router = APIRouter(prefix='/warehouses', tags=['warehouses'])


@router.post('', response_model=WarehouseResponse, status_code=201)
def create_warehouse(req: CreateWarehouseRequest):
    return warehouse_ops.create_warehouse(req.name, req.size)


@router.api_route('/{name}', methods=['GET'], response_model=WarehouseResponse)
def get_warehouse(name: str):
    record = store_warehouses.get_warehouse(name)
    if not record:
        raise HTTPException(status_code=404, detail='warehouse not found')
    return warehouse_lifecycle.warehouse_response(record, warehouse_lifecycle.live_status(record))


@router.get('')
def list_warehouses_endpoint():
    items = [
        {
            'name': record['name'],
            'status': warehouse_lifecycle.live_status(record),
            'size': record['size'],
            'executor_count': record['executor_count'],
        }
        for record in store_warehouses.list_warehouses()
    ]
    return {'warehouses': items, 'count': len(items)}


@router.delete('/{name}', status_code=204)
def delete_warehouse(name: str):
    warehouse_lifecycle.delete_warehouse(name)


@router.post('/{name}/suspend', status_code=200)
def suspend_warehouse(name: str):
    return warehouse_lifecycle.suspend_warehouse(name)


@router.post('/{name}/resume', status_code=200, response_model=WarehouseResponse)
def resume_warehouse(name: str):
    return warehouse_ops.resume_warehouse(name)


@router.post('/{name}/resize', status_code=200, response_model=WarehouseResponse)
def resize_warehouse(name: str, req: ResizeRequest):
    return warehouse_ops.resize_warehouse(name, req.size)
