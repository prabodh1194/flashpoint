"""Safe Snowflake Dynamic Iceberg Table (DIIT) DDL generator and identifier normalizer (#75)."""

import re
from dataclasses import dataclass

MIN_TARGET_LAG_MINUTES = 15
UNSUPPORTED_DIIT_TYPES = frozenset({'VARIANT', 'OBJECT', 'ARRAY', 'GEOGRAPHY', 'GEOMETRY'})
VOLATILE_FLOOR_TOKENS = ('CURRENT_DATE', 'CURRENT_TIMESTAMP', 'SYSDATE', 'GETDATE', 'NOW(')
ISO_TS_RE = re.compile(r'^\d{4}-\d{2}-\d{2}(?:[ T]\d{2}:\d{2}:\d{2})?$')
SAFE_IDENT_RE = re.compile(r'^[A-Za-z_][A-Za-z0-9_$]*$')


@dataclass(frozen=True, kw_only=True)
class ColumnDef:
    name: str
    data_type: str


@dataclass(frozen=True, kw_only=True)
class MirrorSpec:
    tenant: str
    source_table: str
    default_db: str
    default_schema: str
    columns: list[ColumnDef]
    table_type: str = 'BASE TABLE'
    policy_ref_count: int = 0
    ts_col: str = ''
    ts_floor_iso: str = ''
    target_lag_min: int = MIN_TARGET_LAG_MINUTES
    warehouse: str = 'FLASHPOINT_BENCH_WH'
    external_volume: str = 'FP_ICEBERG_VOL'


def canonical_ident(raw: str) -> str:
    """Normalize a Snowflake identifier (unquoted -> UPPER, double-quoted -> exact)."""
    trimmed = raw.strip()
    if len(trimmed) >= 2 and trimmed[0] == '"' and trimmed[-1] == '"':
        return trimmed[1:-1]
    return trimmed.upper()


def canonical_table_name(raw: str, default_db: str, default_schema: str) -> str:
    """Resolve 1-, 2-, or 3-part Snowflake table references into canonical DB.SCHEMA.TABLE."""
    parts = [canonical_ident(p) for p in raw.strip().split('.') if p.strip()]
    db, sch = canonical_ident(default_db), canonical_ident(default_schema)
    if len(parts) == 1:
        return f'{db}.{sch}.{parts[0]}'
    if len(parts) == 2:
        return f'{db}.{parts[0]}.{parts[1]}'
    if len(parts) == 3:
        return f'{parts[0]}.{parts[1]}.{parts[2]}'
    raise ValueError(f'Invalid Snowflake table identifier: {raw}')


def _validate_all_columns(columns: list[ColumnDef]) -> None:
    if not columns:
        raise ValueError('Mirror requires at least one projected column')
    for col in columns:
        base_type = col.data_type.strip().upper().split('(')[0]
        if base_type in UNSUPPORTED_DIIT_TYPES:
            raise ValueError(f'Unsupported DIIT column type {col.data_type} on {col.name}')
        cleaned = col.name.strip().strip('"')
        if not SAFE_IDENT_RE.match(cleaned):
            raise ValueError(f'Unsafe column identifier: {col.name}')


def _validate_floor(ts_col: str, ts_floor_iso: str) -> None:
    if not ts_floor_iso and not ts_col:
        return
    if not ts_col or not ts_floor_iso:
        raise ValueError('Both ts_col and ts_floor_iso are required for time-bounded mirrors')
    if any(tok in ts_floor_iso.upper() for tok in VOLATILE_FLOOR_TOKENS):
        raise ValueError('Non-deterministic time floor breaks INCREMENTAL DIIT refresh')
    if not ISO_TS_RE.match(ts_floor_iso.strip()):
        raise ValueError(f'ts_floor_iso must be an immutable ISO timestamp literal: {ts_floor_iso}')


def validate_mirror_spec(spec: MirrorSpec) -> str:
    """Enforce RAP/DDM, BASE TABLE, DIIT type, lag, and floor gates; return canonical FQN."""
    if spec.table_type.strip().upper() != 'BASE TABLE':
        raise ValueError(f'Refusing to mirror non-base table ({spec.table_type})')
    if spec.policy_ref_count != 0:
        raise ValueError(f'Refusing to mirror table with {spec.policy_ref_count} RAP/DDM policies')
    if spec.target_lag_min < MIN_TARGET_LAG_MINUTES:
        raise ValueError(f'target_lag_min must be >= {MIN_TARGET_LAG_MINUTES} minutes')
    _validate_all_columns(spec.columns)
    _validate_floor(spec.ts_col, spec.ts_floor_iso)
    return canonical_table_name(spec.source_table, spec.default_db, spec.default_schema)


def _project_col_sql(col: ColumnDef) -> str:
    cname = canonical_ident(col.name)
    dtype = col.data_type.strip().upper()
    if dtype.startswith('TIMESTAMP_NTZ') or dtype == 'TIMESTAMP':
        return f'CAST({cname} AS TIMESTAMP_NTZ(6)) AS {cname}'
    if dtype.startswith('TIMESTAMP_LTZ'):
        return f'CAST({cname} AS TIMESTAMP_LTZ(6)) AS {cname}'
    return cname


def tenant_base_location(tenant: str, canonical_fqn: str) -> str:
    """Return tenant-scoped GCS/S3 Iceberg prefix matching #79 STS access boundaries."""
    clean_tenant = re.sub(r'[^a-zA-Z0-9_-]', '_', tenant.strip() or 'default').lower()
    return f'tenants/{clean_tenant}/diit/{canonical_fqn.lower().replace(".", "/")}/'


def build_diit_ddl(spec: MirrorSpec) -> str:
    """Emit safe REFRESH_MODE=INCREMENTAL Snowflake Dynamic Iceberg Table DDL."""
    fqn = validate_mirror_spec(spec)
    db, sch, tbl = fqn.split('.')
    proj = ', '.join(_project_col_sql(c) for c in spec.columns)
    col_id, flr = canonical_ident(spec.ts_col), spec.ts_floor_iso.strip()
    where_sql = f" WHERE {col_id} >= TIMESTAMP '{flr}'" if col_id and flr else ''
    base_loc = tenant_base_location(spec.tenant, fqn)
    return (
        f'CREATE OR REPLACE DYNAMIC ICEBERG TABLE {db}.FLASHPOINT_MIRROR.{sch}_{tbl}_DIIT '  # noqa: S608
        f"TARGET_LAG = '{spec.target_lag_min} minutes' "
        f'REFRESH_MODE = INCREMENTAL INITIALIZE = ON_CREATE '
        f"WAREHOUSE = {canonical_ident(spec.warehouse)} EXTERNAL_VOLUME = '{spec.external_volume}' "
        f"CATALOG = 'SNOWFLAKE' BASE_LOCATION = '{base_loc}' "
        f'AS SELECT {proj} FROM {fqn}{where_sql}'
    )
