"""Cost Center, per-query billing, and table-grain permission routes."""

from fastapi import APIRouter, Header
from pydantic import BaseModel

from application import cost_resources, meters
from application.acl import permissions
from domain.state import assert_tenant_role

router = APIRouter(tags=['costs'])
DEFAULT_COST_DAYS = 30
ADMIN_ROLES = frozenset({'admin'})


class TablePermissionRequest(BaseModel):
    principal: str
    table: str


@router.api_route('/resources', methods=['GET'])
def list_resources():
    rows = cost_resources.list_resource_rows()
    return {'resources': rows, 'count': len(rows)}


@router.api_route('/costs', methods=['GET'])
def get_costs(days: int = DEFAULT_COST_DAYS):
    return cost_resources.build_costs_payload(days)


@router.api_route('/costs/queries', methods=['GET'])
def list_query_costs(warehouse: str = ''):
    rows = meters.list_query_meters(warehouse)
    total_usd = round(sum(r['cost_usd'] for r in rows), 6)
    total_sec = round(sum(r['compute_seconds'] for r in rows), 3)
    return {
        'queries': rows,
        'count': len(rows),
        'total_compute_seconds': total_sec,
        'total_cost_usd': total_usd,
    }


@router.post('/permissions/grant')
def post_grant(
    req: TablePermissionRequest,
    x_flashpoint_role: str = Header(default='admin'),
):
    assert_tenant_role(x_flashpoint_role, ADMIN_ROLES)
    return permissions.grant_table(req.principal, req.table)


@router.post('/permissions/revoke')
def post_revoke(
    req: TablePermissionRequest,
    x_flashpoint_role: str = Header(default='admin'),
):
    assert_tenant_role(x_flashpoint_role, ADMIN_ROLES)
    return permissions.revoke_table(req.principal, req.table)


@router.api_route('/permissions', methods=['GET'])
def list_permissions(
    principal: str = '',
    x_flashpoint_role: str = Header(default='admin'),
):
    assert_tenant_role(x_flashpoint_role, ADMIN_ROLES)
    rows = permissions.list_table_grants(principal)
    return {'permissions': rows, 'count': len(rows)}
