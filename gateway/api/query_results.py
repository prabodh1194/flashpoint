"""Async query polling and materialized Parquet result redirect routes."""

from fastapi import APIRouter, Header, HTTPException
from fastapi.responses import RedirectResponse

from application import query_runner
from config import QUERY_RESULTS_BUCKET
from domain.models import pick
from domain.state import QueryStatus, assert_tenant_owner
from infrastructure import store_queries

router = APIRouter(prefix='/queries', tags=['queries'])

PRESIGNED_URL_EXPIRY_S = 900
REDIRECT_STATUS_CODE = 302


@router.api_route('/{query_id}', methods=['GET'])
def get_query_status(
    query_id: str,
    x_flashpoint_tenant: str = Header(default='default'),
    x_flashpoint_role: str = Header(default='admin'),
):
    record = store_queries.get_query_record(query_id)
    if not record:
        raise HTTPException(status_code=404, detail='query not found')
    assert_tenant_owner(record, x_flashpoint_tenant, x_flashpoint_role)
    return {
        'query_id': query_id,
        'status': record['status'],
        'row_count': pick(record, 'row_count', None),
        'duration_ms': pick(record, 'duration_ms', None),
        'compute_seconds': pick(record, 'compute_seconds', 0.0),
        'bytes_scanned': pick(record, 'bytes_scanned', 0),
        'estimated_cost_usd': pick(record, 'estimated_cost_usd', 0.0),
        'submitted_at': pick(record, 'submitted_at', None),
    }


@router.api_route('/{query_id}/result', methods=['GET'])
def get_query_result(
    query_id: str,
    x_flashpoint_tenant: str = Header(default='default'),
    x_flashpoint_role: str = Header(default='admin'),
):
    record = store_queries.get_query_record(query_id)
    if not record:
        raise HTTPException(status_code=404, detail='query not found')
    assert_tenant_owner(record, x_flashpoint_tenant, x_flashpoint_role)
    if record['status'] != QueryStatus.DONE:
        raise HTTPException(status_code=409, detail=f'query not done (status: {record["status"]})')
    s3_key = pick(record, 's3_key', '')
    if not s3_key:
        raise HTTPException(status_code=404, detail='no materialized result')
    url = query_runner.s3.generate_presigned_url(
        'get_object',
        Params={'Bucket': QUERY_RESULTS_BUCKET, 'Key': s3_key},
        ExpiresIn=PRESIGNED_URL_EXPIRY_S,
    )
    return RedirectResponse(url=url, status_code=REDIRECT_STATUS_CODE)
