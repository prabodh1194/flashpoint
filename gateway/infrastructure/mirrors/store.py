"""Stateless DynamoDB persistence for Snowflake FDN Dynamic Iceberg Table mirrors (#75)."""

import time

from domain.models import pick
from infrastructure import store_queries

MIRROR_KEY_PREFIX = 'mirror#'
MIRROR_RECORD_TYPE = 'fdn_mirror'


def mirror_key(tenant: str, source_table: str) -> str:
    """Return canonical DynamoDB partition key for a tenant-scoped FDN mirror."""
    clean_tenant = tenant.strip() or 'default'
    return f'{MIRROR_KEY_PREFIX}{clean_tenant}#{source_table}'


def put_mirror(tenant: str, source_table: str, record: dict) -> dict:
    """Persist or update a Snowflake FDN mirror record in DynamoDB."""
    key = mirror_key(tenant, source_table)
    payload = {
        **record,
        'qid': key,
        'record_type': MIRROR_RECORD_TYPE,
        'tenant': tenant.strip() or 'default',
        'source_table': source_table,
        'updated_at': time.time(),
    }
    store_queries.put_plan(key, payload)
    return payload


def get_mirror(tenant: str, source_table: str) -> dict:
    """Fetch a single FDN mirror record from DynamoDB, or {} when absent."""
    return store_queries.get_plan(mirror_key(tenant, source_table))


def list_mirrors(tenant: str) -> list[dict]:
    """Return all FDN mirror records owned by a tenant."""
    clean_tenant = tenant.strip() or 'default'
    rows = store_queries.list_all_plan_items()
    return [
        r for r in rows
        if pick(r, 'record_type', '') == MIRROR_RECORD_TYPE
        and pick(r, 'tenant', '') == clean_tenant
    ]


def promote_mirror(tenant: str, source_table: str, verified_sha: str) -> dict:
    """Promote a CANARY mirror to ACTIVE after 1-shot SHA-256 parity verification."""
    key = mirror_key(tenant, source_table)
    store_queries.update_plan_status(
        key, 'ACTIVE', canary_runs_left=0, verified_sha=verified_sha, promoted_at=time.time()
    )
    return get_mirror(tenant, source_table)
