"""In-memory table-grain ACL adapter for local_dev."""

from application import meters
from application.acl import permissions
from domain.models import query_meter_row

_acl_db: dict[str, dict] = {}
_query_meter_db: list[dict] = []


def _acl_key(principal: str, table: str) -> str:
    return f'{principal.strip()}#{table.strip().lower()}'


def _write_acl(principal: str, table: str, state: str) -> dict:
    clean_p, clean_t = principal.strip(), table.strip().lower()
    allowed = state == permissions.STATE_GRANTED
    row = {'principal': clean_p, 'table': clean_t, 'allowed': allowed}
    _acl_db[_acl_key(clean_p, clean_t)] = row
    return row


def _grant_acl(principal: str, table: str) -> dict:
    return _write_acl(principal, table, permissions.STATE_GRANTED)


def _revoke_acl(principal: str, table: str) -> dict:
    return _write_acl(principal, table, permissions.STATE_REVOKED)


def _acl_state(principal: str, table: str) -> str:
    key = _acl_key(principal, table)
    if key not in _acl_db:
        return permissions.STATE_UNSET
    return permissions.STATE_GRANTED if bool(_acl_db[key]['allowed']) else permissions.STATE_REVOKED


def _list_grants(principal: str = '') -> list[dict]:
    rows = list(_acl_db.values())
    return [r for r in rows if not principal or r['principal'] == principal]


def _meter_accrue_query(
    warehouse_name: str, qid: str, compute_seconds: float, bytes_scanned: int, cost_usd: float
) -> None:
    _query_meter_db.append(
        query_meter_row(warehouse_name, qid, compute_seconds, bytes_scanned, cost_usd)
    )
    meters.accrue(warehouse_name, compute_seconds, cost_usd)


def _meter_list_queries(warehouse_name: str = '') -> list[dict]:
    if not warehouse_name:
        return [dict(row) for row in _query_meter_db]
    return [dict(row) for row in _query_meter_db if row['warehouse_name'] == warehouse_name]


def install_local_acl() -> None:
    """Install in-memory ACL and per-query metering handlers for local_dev."""
    permissions.grant_table = _grant_acl  # ty: ignore[invalid-assignment]
    permissions.revoke_table = _revoke_acl  # ty: ignore[invalid-assignment]
    permissions.table_grant_state = _acl_state  # ty: ignore[invalid-assignment]
    permissions.list_table_grants = _list_grants  # ty: ignore[invalid-assignment]
    meters.accrue_query = _meter_accrue_query  # ty: ignore[invalid-assignment]
    meters.list_query_meters = _meter_list_queries  # ty: ignore[invalid-assignment]
