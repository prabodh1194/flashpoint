"""Pydantic API models and typed domain value objects."""

import time
from dataclasses import dataclass

from pydantic import BaseModel, Field, field_validator


def pick(row: dict, key: str, fallback):
    if key in row:
        return row[key]
    return fallback


def query_meter_row(
    warehouse_name: str, qid: str, compute_seconds: float, bytes_scanned: int, cost_usd: float
) -> dict:
    """Build a canonical per-query meter payload shared across storage adapters."""
    return {
        'qid': qid,
        'warehouse_name': warehouse_name,
        'day': time.strftime('%Y-%m-%d'),
        'compute_seconds': float(compute_seconds),
        'bytes_scanned': int(max(0, bytes_scanned)),
        'cost_usd': float(cost_usd),
    }


@dataclass(frozen=True, kw_only=True)
class SyncQueryData:
    columns: list[str]
    rows: list[list[str]]
    duration_ms: int


@dataclass(frozen=True, kw_only=True)
class LaunchResult:
    task_arn: str
    task_ip: str
    endpoint: str
    executor_arns: list[str]


@dataclass(frozen=True, kw_only=True)
class DurationParse:
    matched: bool
    ms: int = 0


@dataclass(frozen=True, kw_only=True)
class TaskBreakdown:
    matched: bool
    total_ms: int = 0
    median_task_ms: int = 0
    has_task_count: bool = False
    task_count: int = 0


@dataclass(frozen=True, kw_only=True)
class WarehouseTotals:
    today: float
    d7: float
    d30: float


@dataclass(frozen=True, kw_only=True)
class MonthlyEstimate:
    known: bool
    amount: float = 0.0


class CreateWarehouseRequest(BaseModel):
    name: str
    size: str = 'XS'

    @field_validator('name')
    @classmethod
    def name_must_not_be_blank(cls, v: str) -> str:
        trimmed = v.strip()
        if not trimmed:
            raise ValueError('warehouse name must not be blank')
        return trimmed


class WarehouseResponse(BaseModel):
    name: str
    task_arn: str | None = None
    endpoint: str | None = None
    status: str
    size: str = 'XS'
    executor_count: int = 1
    owner: str = 'default'


class QueryRequest(BaseModel):
    sql: str


class CatalogPreviewRequest(BaseModel):
    database: str = 'default'
    table: str
    limit: int = 20


class ResizeRequest(BaseModel):
    size: str


class ColumnTreatment(BaseModel):
    operator: str
    entries: list[list[str]]


class DagNode(BaseModel):
    id: int
    name: str
    duration_ms: int | None = None
    median_task_ms: int | None = None
    task_count: int | None = None
    summary_metric: str | None = None
    treatments: list[ColumnTreatment] | None = None
    metrics: dict[str, str] = {}
    is_shuffle: bool = False
    has_skew: bool = False
    has_spill: bool = False


class DagEdge(BaseModel):
    from_: int = Field(alias='from')
    to: int
    is_shuffle: bool = False

    model_config = {'populate_by_name': True}


class QueryProfile(BaseModel):
    nodes: list[DagNode]
    edges: list[DagEdge]
    duration_ms: int | None = None


class QueryResponse(BaseModel):
    query_id: str
    columns: list[str]
    rows: list[list]
    duration_ms: int
    row_count: int
    compute_seconds: float = 0.0
    bytes_scanned: int = 0
    estimated_cost_usd: float = 0.0
    profile: QueryProfile | None = None
    optimized: bool = False
    strategy: str | None = None


class ProofStepModel(BaseModel):
    rule_id: str
    summary: str = ''


class OptimizeResponse(BaseModel):
    query_id: str
    baseline_ms: int
    bespoke_ms: int
    speedup: float
    strategy: str
    rationale: str
    bespoke_sql: str
    spark_conf: dict[str, str]
    verified_sha: str
    pinned: bool
    cold_ms: int | None = None
    warm_ms: int | None = None
    vcpu_parity: str = '16-vCPU core parity'
    patch_id: str = ''
    est_shuffle_saved_mb: float = 0.0
    est_manifest_puts_saved: int = 0
    est_cost_delta_pct: float = 0.0
    fuzz_ms: float = 0.0
    proof_steps: list[ProofStepModel] = []
    baseline_profile: QueryProfile | None = None
    bespoke_profile: QueryProfile | None = None


class MirrorColumnModel(BaseModel):
    name: str
    data_type: str


class MirrorUpsertRequest(BaseModel):
    source_table: str
    default_db: str = 'PROD'
    default_schema: str = 'PUBLIC'
    columns: list[MirrorColumnModel]
    full_columns: bool = False
    table_type: str = 'BASE TABLE'
    policy_ref_count: int = 0
    ts_col: str = ''
    ts_floor_iso: str = ''
    target_lag_min: int = 15
    warehouse: str = 'FLASHPOINT_BENCH_WH'
    external_volume: str = 'FP_ICEBERG_VOL'
    spark_view: str = ''
    metadata_location: str = ''
    snapshot_ts_ms: int = 0
    size_gb: float = 1.0
    verified_sha: str = ''


class MirrorResponse(BaseModel):
    source_table: str
    mirror_name: str
    base_location: str
    metadata_location: str = ''
    status: str
    diit_ddl: str = ''
    canary_runs_left: int = 0
    verified_sha: str = ''


class OffloadPlanRequest(BaseModel):
    sql: str
    default_db: str = 'PROD'
    default_schema: str = 'PUBLIC'
    max_staleness_s: int = 900
    est_exec_s: float = 4.0
    sf_warehouse_cold: bool = True


class OffloadPlanResponse(BaseModel):
    target: str
    reason: str
    spark_sql: str = ''
    recommended_gear: str = 'spark_spot'
    matched_mirrors: list[str] = []
    est_sf_cost_usd: float = 0.0
    est_fp_cost_usd: float = 0.0
    est_savings_usd: float = 0.0
