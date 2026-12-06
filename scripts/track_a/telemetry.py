"""Spark UI REST telemetry capture for SQL DAGs and stage skew/spill metrics."""

import json
import time
import urllib.request
from typing import Any

from track_a import config
from track_a.config import HTTP_TIMEOUT_S, POLL_INTERVAL_S, SPARK_UI_PORT
from track_a.models import RunTelemetry, StageQuantiles, Watermarks, pick

QUANTILE_SPEC = '0.0,0.5,0.95,0.99,1.0'
Q_P50 = 1
Q_P99 = 3
Q_MAX = 4
MIN_QUANTILES = 5
SQL_SETTLE_TIMEOUT_S = 5.0
MAX_OPERATORS_LOGGED = 25


def _ui_get(path: str) -> Any:
    url = f'http://{config.SPARK_UI_HOST}:{SPARK_UI_PORT}/api/v1{path}'
    with urllib.request.urlopen(url, timeout=HTTP_TIMEOUT_S) as resp:
        return json.loads(resp.read().decode())


def resolve_app_id() -> str:
    """Return the active Spark Connect application ID from Spark UI."""
    apps = _ui_get('/applications')
    return str(apps[0]['id']) if apps else ''


def snapshot_watermarks(app_id: str) -> Watermarks:
    """Capture current max SQL execution ID and stage ID before a query."""
    sqls = _ui_get(f'/applications/{app_id}/sql?details=false')
    stages = _ui_get(f'/applications/{app_id}/stages')
    return Watermarks(
        max_sql=max((int(q['id']) for q in sqls), default=-1),
        max_stage=max((int(s['stageId']) for s in stages), default=-1),
    )


def _part_skew_ratio(shuf: list[Any]) -> float:
    if len(shuf) < MIN_QUANTILES:
        return 1.0
    return float(shuf[Q_MAX]) / max(float(shuf[Q_P50]), 1.0)


def _fetch_stage_quantiles(app_id: str, stage: dict[str, Any]) -> StageQuantiles:
    if pick(stage, 'status', '') != 'COMPLETE' or int(pick(stage, 'numCompleteTasks', 0)) <= 0:
        return StageQuantiles(p50_ms=0.0, p99_ms=0.0, max_ms=0.0, part_skew=1.0)
    sid = int(stage['stageId'])
    attempt = int(pick(stage, 'attemptId', 0))
    summary = _ui_get(
        f'/applications/{app_id}/stages/{sid}/{attempt}/taskSummary?quantiles={QUANTILE_SPEC}'
    )
    times = pick(summary, 'executorRunTime', [])
    shuf = pick(pick(summary, 'shuffleReadMetrics', {}), 'readBytes', [])
    return StageQuantiles(
        p50_ms=float(times[Q_P50]) if len(times) >= MIN_QUANTILES else 0.0,
        p99_ms=float(times[Q_P99]) if len(times) >= MIN_QUANTILES else 0.0,
        max_ms=float(times[Q_MAX]) if len(times) >= MIN_QUANTILES else 0.0,
        part_skew=_part_skew_ratio(shuf),
    )


def _find_completed_sql(app_id: str, prev_sql: int) -> int:
    sqls = _ui_get(f'/applications/{app_id}/sql?details=false')
    newer = [
        int(q['id'])
        for q in sqls
        if int(q['id']) > prev_sql and pick(q, 'status', '') == 'COMPLETED'
    ]
    return newer[-1] if newer else -1


def _wait_new_sql_id(app_id: str, prev_sql: int) -> int:
    deadline = time.time() + SQL_SETTLE_TIMEOUT_S
    while time.time() < deadline:
        sql_id = _find_completed_sql(app_id, prev_sql)
        if sql_id >= 0:
            return sql_id
        time.sleep(POLL_INTERVAL_S)
    return -1


def _extract_dag_operators(app_id: str, sql_id: int) -> list[str]:
    if sql_id < 0:
        return []
    detail = _ui_get(f'/applications/{app_id}/sql/{sql_id}?details=true')
    nodes = pick(detail, 'nodes', [])
    return [str(n['nodeName']) for n in nodes if 'nodeName' in n and n['nodeName']][
        :MAX_OPERATORS_LOGGED
    ]


def _sum_stage_field(stages: list[dict[str, Any]], key: str) -> int:
    return sum(int(pick(stage, key, 0)) for stage in stages)


def collect_run_telemetry(
    app_id: str,
    marks: Watermarks,
    wall_ms: float,
    out_rows: int,
) -> RunTelemetry:
    """Collect ground-truth Spark UI stage metrics and DAG operators after a run."""
    sql_id = _wait_new_sql_id(app_id, marks.max_sql)
    stages = [s for s in _ui_get(f'/applications/{app_id}/stages') if int(s['stageId']) > marks.max_stage]
    quantiles = [_fetch_stage_quantiles(app_id, st) for st in stages]
    p50_ms = max((q.p50_ms for q in quantiles), default=1.0)
    p99_ms = max((q.p99_ms for q in quantiles), default=0.0)
    return RunTelemetry(
        wall_ms=round(wall_ms, 2),
        sql_id=sql_id,
        out_rows=out_rows,
        stage_count=len(stages),
        shuffle_read_bytes=_sum_stage_field(stages, 'shuffleReadBytes'),
        shuffle_write_bytes=_sum_stage_field(stages, 'shuffleWriteBytes'),
        disk_spill_bytes=_sum_stage_field(stages, 'diskBytesSpilled'),
        mem_spill_bytes=_sum_stage_field(stages, 'memoryBytesSpilled'),
        p50_task_ms=round(p50_ms, 2),
        p99_task_ms=round(p99_ms, 2),
        max_task_ms=round(max((q.max_ms for q in quantiles), default=0.0), 2),
        p99_p50_ratio=round(p99_ms / max(p50_ms, 1.0), 2),
        max_median_part_skew=round(max((q.part_skew for q in quantiles), default=1.0), 2),
        operators=_extract_dag_operators(app_id, sql_id),
    )
