"""Typed domain value objects for the Track A adaptive query planner."""

from dataclasses import dataclass


def pick(row: dict, key: str, fallback):
    """Return row[key] when present, otherwise fallback."""
    if key in row:
        return row[key]
    return fallback


@dataclass(frozen=True, kw_only=True)
class DatasetPaths:
    fhvhv_part_path: str
    feb_ref_path: str
    yellow_mar_path: str


@dataclass(frozen=True, kw_only=True)
class DatasetProfile:
    fhvhv_mar_rows: int
    yellow_feb_rows: int
    yellow_mar_rows: int
    feb_corridor_rows: int
    pre_avg_daily_trips: float
    post_avg_daily_trips: float
    pre_base_null_pct: float
    yellow_pre_ratecode_null_pct: float
    yellow_post_ratecode_null_pct: float
    pre_top_zones: list[int]
    post_top_zones: list[int]


@dataclass(frozen=True, kw_only=True)
class Watermarks:
    max_sql: int
    max_stage: int


@dataclass(frozen=True, kw_only=True)
class StageQuantiles:
    p50_ms: float
    p99_ms: float
    max_ms: float
    part_skew: float


@dataclass(frozen=True, kw_only=True)
class RunTelemetry:
    wall_ms: float
    sql_id: int
    out_rows: int
    stage_count: int
    shuffle_read_bytes: int
    shuffle_write_bytes: int
    disk_spill_bytes: int
    mem_spill_bytes: int
    p50_task_ms: float
    p99_task_ms: float
    max_task_ms: float
    p99_p50_ratio: float
    max_median_part_skew: float
    operators: list[str]


@dataclass(frozen=True, kw_only=True)
class InvariantResult:
    passed: bool
    daily_trips: int
    volume_ratio: float
    zone_jaccard: float
    dim_rows: int


@dataclass(frozen=True, kw_only=True)
class DriftCheck:
    triggered: bool
    reason: str


@dataclass(frozen=True, kw_only=True)
class EquivalenceResult:
    ok: bool
    message: str
    digests: dict[int, str]


@dataclass(frozen=True, kw_only=True)
class PromotionResult:
    promoted: bool
    equivalence_ok: bool
    equivalence_msg: str
    sample_digests: dict[int, str]
    speedup: float
    status: str


@dataclass(frozen=True, kw_only=True)
class PlanRegistry:
    top_zones: list[int]
    pre_avg_daily_trips: float
    unsafe_rejected: bool
    promotion: PromotionResult
    status: str
    rollback_day: int = 0
    rollback_reason: str = ''


@dataclass(frozen=True, kw_only=True)
class RunRecord:
    phase: str
    day: int
    telemetry: RunTelemetry
    eq_ok: bool = True
    sha256: str = ''
    inv_passed: bool = True
    daily_trips: int = 0
    volume_ratio: float = 1.0
    zone_jaccard: float = 1.0
    rolled_back: bool = False
    canary: dict[str, object] | None = None


@dataclass(frozen=True, kw_only=True)
class PrototypeReport:
    dataset: DatasetProfile
    registry: PlanRegistry
    runs: list[RunRecord]
