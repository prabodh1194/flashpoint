"""Shared ephemeral state, per-query cost math, and tenant/RBAC guards."""

import re
import time
from collections import deque
from dataclasses import dataclass
from enum import StrEnum

from fastapi import HTTPException

from config import REAL_HOURLY_RATE
from domain.models import pick

MS_PER_SECOND = 1000
SECONDS_PER_HOUR = 3600
IDENT_RE = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*$')
_WRITE_SQL_PREFIXES = (
    'CREATE ',
    'DROP ',
    'ALTER ',
    'INSERT ',
    'DELETE ',
    'UPDATE ',
    'TRUNCATE ',
    'MERGE ',
)
_VALID_ROLES = frozenset({'admin', 'analyst', 'viewer'})
_ROLE_ALIASES = {
    'warehouse-operator': 'analyst',
    'data-writer': 'analyst',
    'data-reader': 'viewer',
}
WRITE_ROLES = frozenset({'admin', 'analyst'})
query_history: deque[dict] = deque(maxlen=500)


@dataclass(frozen=True, kw_only=True)
class QueryCost:
    compute_seconds: float
    estimated_cost_usd: float


def query_cost(size: str, duration_ms: int) -> QueryCost:
    """Attribute per-query compute seconds and estimated USD cost from warehouse size."""
    secs = round(max(0, duration_ms) / MS_PER_SECOND, 3)
    rate_key = size if size in REAL_HOURLY_RATE else 'XS'
    cost = round(secs / SECONDS_PER_HOUR * REAL_HOURLY_RATE[rate_key], 6)
    return QueryCost(compute_seconds=secs, estimated_cost_usd=cost)


def normalise_role(role: str) -> str:
    """Resolve user/IAM role aliases to canonical RBAC roles."""
    raw = role.strip().lower() or 'admin'
    return pick(_ROLE_ALIASES, raw, raw)


def assert_tenant_role(role: str, allowed: frozenset[str]) -> None:
    """Enforce RBAC roles at route entry."""
    norm = normalise_role(role)
    if norm not in _VALID_ROLES or norm not in allowed:
        raise HTTPException(status_code=403, detail=f'role {norm!r} not permitted')


def is_privileged(principal: str, role: str) -> bool:
    """Return True for platform admins or the default system tenant/principal."""
    clean = principal.strip() or 'default'
    return clean == 'default' or normalise_role(role) == 'admin'


def assert_tenant_owner(record: dict, tenant: str, role: str) -> None:
    """Enforce multi-tenant isolation unless caller is platform admin."""
    owner = str(pick(record, 'owner', 'default'))
    norm_tenant = tenant.strip() or 'default'
    if not is_privileged(norm_tenant, role) and owner != norm_tenant:
        raise HTTPException(status_code=403, detail='forbidden: tenant mismatch')


def assert_sql_allowed(sql: str, role: str) -> None:
    """Block DDL/DML mutations when caller role is read-only."""
    if normalise_role(role) != 'viewer':
        return
    upper = ' '.join(sql.strip().upper().split())
    if upper.startswith(_WRITE_SQL_PREFIXES):
        raise HTTPException(status_code=403, detail='viewer role cannot execute mutating SQL')


@dataclass(frozen=True, kw_only=True)
class TableRef:
    namespace: str
    table: str


def _list_table_refs(spark) -> list[TableRef]:
    refs: list[TableRef] = []
    for db in [
        str(r[0]) for r in spark.sql('SHOW DATABASES').collect() if IDENT_RE.match(str(r[0]))
    ]:
        for row in spark.sql(f'SHOW TABLES IN `{db}`').collect():
            tbl = str(row['tableName'])
            if IDENT_RE.match(tbl):
                refs.append(TableRef(namespace='temp' if row['isTemporary'] else db, table=tbl))
    return refs


def _build_catalog(spark, refs: list[TableRef]) -> dict[str, dict[str, list[dict[str, str]]]]:
    catalog: dict[str, dict[str, list[dict[str, str]]]] = {}
    for r in refs:
        ref = f'`{r.table}`' if r.namespace == 'temp' else f'`{r.namespace}`.`{r.table}`'
        cols = spark.sql(f'DESCRIBE {ref}').collect()
        catalog.setdefault(r.namespace, {})[r.table] = [
            {'name': str(c['col_name']), 'type': str(c['data_type']).upper()}
            for c in cols
            if c['col_name'] and not str(c['col_name']).startswith('#')
        ]
    return catalog


def collect_spark_catalog(spark) -> dict[str, dict[str, list[dict[str, str]]]]:
    """Collect databases, tables, and temp views visible in a Spark Connect session."""
    return _build_catalog(spark, _list_table_refs(spark))


class QueryStatus(StrEnum):
    """Lifecycle states for async query records in DynamoDB.

    - QUEUED: submitted to DDB, waiting for worker execution
    - RUNNING: Spark execution in progress
    - DONE: Parquet materialized to S3
    - FAILED: execution raised an error
    - CANCELLED: interrupted via Spark Connect cancel
    """

    QUEUED = 'queued'
    RUNNING = 'running'
    DONE = 'done'
    FAILED = 'failed'
    CANCELLED = 'cancelled'


def record_history(qid: str, sql: str, name: str, status: str, started: float) -> dict:
    """Append a base query-history entry and return it for optional enrichment."""
    entry: dict = {
        'query_id': qid,
        'sql': sql,
        'status': status,
        'duration_ms': int((time.time() - started) * MS_PER_SECOND),
        'row_count': 0,
        'name': name,
        'ts': time.strftime('%H:%M:%S', time.localtime()),
    }
    query_history.append(entry)
    return entry
