"""Table-grain grant/revoke access control persisted to DynamoDB."""

import re

from fastapi import HTTPException

from domain.models import pick
from domain.state import is_privileged
from infrastructure.ddb_codec import meters_table

ACL_PK = 'acl:table'
STATE_GRANTED = 'granted'
STATE_REVOKED = 'revoked'
STATE_UNSET = 'unset'
_SQL_TABLE_RE = re.compile(
    r'\b(?:FROM|JOIN|INTO|TABLE|DESCRIBE|TRUNCATE|UPDATE)\s+([`A-Za-z_][`A-Za-z0-9_.]*)',
    re.IGNORECASE,
)
_TENANT_PATH_RE = re.compile(
    r'(?:tenants/([A-Za-z0-9_-]+)/|tenant_([A-Za-z0-9_-]+)\.)',
    re.IGNORECASE,
)


def _write_table_grant(principal: str, table: str, state: str) -> dict:
    clean_p = principal.strip()
    clean_t = table.strip().lower()
    allowed = state == STATE_GRANTED
    meters_table().put_item(
        Item={
            'pk': ACL_PK,
            'sk': f'{clean_p}#{clean_t}',
            'principal': clean_p,
            'table_name': clean_t,
            'allowed': allowed,
        }
    )
    return {'principal': clean_p, 'table': clean_t, 'allowed': allowed}


def grant_table(principal: str, table: str) -> dict:
    """Persist an explicit table grant for principal in DynamoDB."""
    return _write_table_grant(principal, table, STATE_GRANTED)


def revoke_table(principal: str, table: str) -> dict:
    """Persist an explicit table revoke for principal in DynamoDB."""
    return _write_table_grant(principal, table, STATE_REVOKED)


def table_grant_state(principal: str, table: str) -> str:
    """Return 'granted', 'revoked', or 'unset' for a principal-table pair."""
    sk = f'{principal.strip()}#{table.strip().lower()}'
    resp = meters_table().get_item(Key={'pk': ACL_PK, 'sk': sk})
    item = pick(resp, 'Item', None)
    if not item or 'allowed' not in item:
        return STATE_UNSET
    return STATE_GRANTED if bool(item['allowed']) else STATE_REVOKED


def list_table_grants(principal: str = '') -> list[dict]:
    """List persisted table-grain grants and revokes."""
    items = pick(meters_table().scan(), 'Items', [])
    out: list[dict] = []
    for item in items:
        if pick(item, 'pk', '') != ACL_PK:
            continue
        p = str(pick(item, 'principal', ''))
        if principal and p != principal:
            continue
        out.append(
            {
                'principal': p,
                'table': str(pick(item, 'table_name', '')),
                'allowed': bool(pick(item, 'allowed', True)),
            }
        )
    return out


def _is_revoked(principal: str, ref: str) -> bool:
    cands = [ref, ref.rsplit('.', 1)[-1]] if '.' in ref else [ref]
    return any(table_grant_state(principal, cand) == STATE_REVOKED for cand in cands)


def assert_table_access(principal: str, role: str, sql: str) -> None:
    """Reject SQL referencing tables revoked for non-admin principals."""
    clean_p = principal.strip() or 'default'
    if is_privileged(clean_p, role):
        return
    refs = {raw.replace('`', '').strip().lower() for raw in _SQL_TABLE_RE.findall(sql)}
    denied = [ref for ref in sorted(refs) if ref and _is_revoked(clean_p, ref)]
    if denied:
        raise HTTPException(
            status_code=403, detail=f'access denied: {clean_p!r} revoked on table {denied[0]}'
        )


def assert_tenant_path(sql: str, tenant: str, role: str) -> None:
    """Reject cross-tenant GCS/S3 paths or tenant_<id> schemas for non-admin callers."""
    clean_t = tenant.strip().lower() or 'default'
    if is_privileged(clean_t, role):
        return
    refs = {pair[0] or pair[1] for pair in _TENANT_PATH_RE.findall(sql)}
    foreign = [r.lower() for r in sorted(refs) if r.lower() != clean_t]
    if foreign:
        msg = f'access denied: cross-tenant path {foreign[0]!r} blocked for {clean_t!r}'
        raise HTTPException(status_code=403, detail=msg)
