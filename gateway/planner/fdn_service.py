"""Gateway service orchestration for Snowflake FDN mirror registration and offload routing (#75)."""

import time
from dataclasses import dataclass

from fastapi import HTTPException

from domain.models import (
    MirrorResponse,
    MirrorUpsertRequest,
    OffloadPlanRequest,
    OffloadPlanResponse,
    pick,
)
from infrastructure.mirrors import store
from planner import fdn_ddl, fdn_router

MS_PER_S = 1000
SECS_PER_MIN = 60
FRESH_CACHE_TTL_MS = 60_000


@dataclass(frozen=True, kw_only=True)
class CompiledMirror:
    fqn: str
    ddl: str


def _to_mirror_response(row: dict) -> MirrorResponse:
    return MirrorResponse(
        source_table=str(row['source_table']),
        mirror_name=str(row['mirror_name']),
        base_location=str(row['base_location']),
        metadata_location=str(pick(row, 'metadata_location', '')),
        status=str(row['status']),
        diit_ddl=str(pick(row, 'diit_ddl', '')),
        canary_runs_left=int(pick(row, 'canary_runs_left', 0)),
        verified_sha=str(pick(row, 'verified_sha', '')),
    )


def _build_spec(tenant: str, req: MirrorUpsertRequest) -> fdn_ddl.MirrorSpec:
    cols = [fdn_ddl.ColumnDef(name=c.name, data_type=c.data_type) for c in req.columns]
    return fdn_ddl.MirrorSpec(
        tenant=tenant, source_table=req.source_table,
        default_db=req.default_db, default_schema=req.default_schema,
        columns=cols, table_type=req.table_type,
        policy_ref_count=req.policy_ref_count, ts_col=req.ts_col,
        ts_floor_iso=req.ts_floor_iso, target_lag_min=req.target_lag_min,
        warehouse=req.warehouse, external_volume=req.external_volume,
    )


def _compile_spec(spec: fdn_ddl.MirrorSpec) -> CompiledMirror:
    try:
        return CompiledMirror(
            fqn=fdn_ddl.validate_mirror_spec(spec),
            ddl=fdn_ddl.build_diit_ddl(spec),
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


def _build_mirror_record(
    tenant: str, compiled: CompiledMirror, spec: fdn_ddl.MirrorSpec, req: MirrorUpsertRequest
) -> dict:
    now_ms = int(time.time() * MS_PER_S)
    snap_ms = req.snapshot_ts_ms if req.snapshot_ts_ms > 0 else now_ms
    _, sch, tbl = compiled.fqn.split('.')
    return {
        'mirror_name': f'{sch}_{tbl}_DIIT',
        'spark_view': req.spark_view or tbl.lower(),
        'base_location': fdn_ddl.tenant_base_location(tenant, compiled.fqn),
        'metadata_location': req.metadata_location,
        'columns': [fdn_ddl.canonical_ident(c.name) for c in spec.columns],
        'full_columns': req.full_columns,
        'ts_col': fdn_ddl.canonical_ident(req.ts_col) if req.ts_col else '',
        'ts_floor_iso': req.ts_floor_iso.strip(),
        'target_lag_s': req.target_lag_min * SECS_PER_MIN,
        'snapshot_ts_ms': snap_ms,
        'verified_fresh_until_ms': now_ms + FRESH_CACHE_TTL_MS if req.metadata_location else 0,
        'size_gb': req.size_gb,
        'status': 'ACTIVE' if req.verified_sha else 'CANARY',
        'canary_runs_left': 0 if req.verified_sha else 1,
        'verified_sha': req.verified_sha,
        'diit_ddl': compiled.ddl,
    }


def upsert_mirror(tenant: str, req: MirrorUpsertRequest) -> MirrorResponse:
    """Validate RAP/DDM + DIIT gates, persist CANARY mirror in DynamoDB, or promote on SHA proof."""
    spec = _build_spec(tenant, req)
    compiled = _compile_spec(spec)
    if req.verified_sha and store.get_mirror(tenant, compiled.fqn):
        promoted = store.promote_mirror(tenant, compiled.fqn, req.verified_sha)
        return _to_mirror_response(promoted)
    rec = _build_mirror_record(tenant, compiled, spec, req)
    return _to_mirror_response(store.put_mirror(tenant, compiled.fqn, rec))


def plan_offload(tenant: str, req: OffloadPlanRequest) -> OffloadPlanResponse:
    """Evaluate safety, freshness, projection, containment, and cost gates for offload routing."""
    mirrors = store.list_mirrors(tenant)
    now_ms = int(time.time() * MS_PER_S)
    r_in = fdn_router.RouteInput(
        sql=req.sql, default_db=req.default_db, default_schema=req.default_schema,
        max_staleness_s=req.max_staleness_s, est_exec_s=req.est_exec_s,
        sf_warehouse_cold=req.sf_warehouse_cold,
    )
    dec = fdn_router.route_snowflake_query(r_in, mirrors, now_ms)
    return OffloadPlanResponse(
        target=dec.target, reason=dec.reason, spark_sql=dec.spark_sql,
        recommended_gear=dec.recommended_gear,
        matched_mirrors=dec.matched_mirrors or [],
        est_sf_cost_usd=dec.est_sf_cost_usd, est_fp_cost_usd=dec.est_fp_cost_usd,
        est_savings_usd=dec.est_savings_usd,
    )
