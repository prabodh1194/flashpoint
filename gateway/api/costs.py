"""Cost Center routes — tagged resource inventory and cost series."""

from fastapi import APIRouter

from application import cost_resources

router = APIRouter(tags=['costs'])
DEFAULT_COST_DAYS = 30


@router.api_route('/resources', methods=['GET'])
def list_resources():
    rows = cost_resources.list_resource_rows()
    return {'resources': rows, 'count': len(rows)}


@router.api_route('/costs', methods=['GET'])
def get_costs(days: int = DEFAULT_COST_DAYS):
    return cost_resources.build_costs_payload(days)
