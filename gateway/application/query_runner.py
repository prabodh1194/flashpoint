"""Sync and async Spark Connect query execution, ID hashing, and DAG attachment."""

import concurrent.futures
import hashlib
import logging
import time

import boto3
from fastapi import HTTPException

import config
from application import meters
from domain.dag_transform import extract_bytes_scanned
from domain.models import QueryResponse, SyncQueryData, pick
from domain.state import QueryStatus, query_cost, record_history
from infrastructure import dag_client, spark_client, store_queries, store_warehouses

log = logging.getLogger(__name__)
s3 = boto3.client('s3', region_name=config.REGION)

QUERY_ID_HEX_LEN = 16
MS_PER_SECOND = 1000
MAX_ERROR_LEN = 1000
HTTP_GATEWAY_TIMEOUT = 504
QUERY_TIMEOUT_S = config.QUERY_TIMEOUT_S


def query_id(sql: str, warehouse_name: str = '') -> str:
    """Compute a deterministic query ID, optionally salted by warehouse snapshot."""
    salt = ''
    if warehouse_name:
        wh = store_warehouses.get_warehouse(warehouse_name)
        salt = str(pick(wh, 'created_at', '')) if wh else ''
    normalized = ' '.join(sql.strip().lower().split()) + salt
    return hashlib.sha256(normalized.encode()).hexdigest()[:QUERY_ID_HEX_LEN]


def fetch_query_dag(warehouse: dict, sid: str) -> dict:
    app_id = pick(warehouse, 'app_id', '') or ''
    result = dag_client.fetch_query_dag_by_session(warehouse['task_ip'], sid, app_id)
    resolved = dag_client.resolve_app_id(warehouse['task_ip'])
    if resolved:
        warehouse['app_id'] = resolved
    return result


def run_bounded_sql(name: str, endpoint: str, sql: str, qid: str) -> SyncQueryData:
    """Execute SQL once on Spark Connect under QUERY_TIMEOUT_S without recording history."""
    spark = spark_client.get_session(endpoint, name)
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)

    def _collect() -> SyncQueryData:
        spark.addTag(qid)
        started = time.time()
        df = spark.sql(sql)
        collected = df.collect()
        return SyncQueryData(
            columns=list(df.columns),
            rows=[[str(val) for val in row] for row in collected],
            duration_ms=int((time.time() - started) * MS_PER_SECOND),
        )

    future = pool.submit(_collect)
    pool.shutdown(wait=False)
    return future.result(timeout=QUERY_TIMEOUT_S)


def record_sync_success(
    sql: str, name: str, data: SyncQueryData, profile: dict, strategy: str = ''
) -> QueryResponse:
    """Attach timing, bytes scanned, and per-query cost to DDB meters and QueryResponse."""
    qid, started = query_id(sql), time.time() - (data.duration_ms / MS_PER_SECOND)
    wh = store_warehouses.get_warehouse(name)
    qcost = query_cost(str(pick(wh, 'size', 'XS')) if wh else 'XS', data.duration_ms)
    bytes_scanned = extract_bytes_scanned(profile)
    if profile:
        profile['duration_ms'] = data.duration_ms
    entry = record_history(qid, sql, name, 'success', started)
    entry.update(
        {
            'duration_ms': data.duration_ms,
            'row_count': len(data.rows),
            'profile': profile or None,
            'compute_seconds': qcost.compute_seconds,
            'bytes_scanned': bytes_scanned,
            'estimated_cost_usd': qcost.estimated_cost_usd,
        }
    )
    store_queries.put_query_record(
        qid,
        {
            'warehouse_name': name,
            'owner': str(pick(wh, 'owner', 'default')) if wh else 'default',
            'sql': sql,
            'status': QueryStatus.DONE,
            'duration_ms': data.duration_ms,
            'row_count': len(data.rows),
            'compute_seconds': qcost.compute_seconds,
            'bytes_scanned': bytes_scanned,
            'estimated_cost_usd': qcost.estimated_cost_usd,
        },
    )
    meters.accrue_query(name, qid, qcost.compute_seconds, bytes_scanned, qcost.estimated_cost_usd)
    log.info(
        'Query %s on %s: %dms, %d B scanned ($%.6f)',
        qid,
        name,
        data.duration_ms,
        bytes_scanned,
        qcost.estimated_cost_usd,
    )
    return QueryResponse(
        query_id=qid,
        columns=data.columns,
        rows=data.rows,
        duration_ms=data.duration_ms,
        row_count=len(data.rows),
        compute_seconds=qcost.compute_seconds,
        bytes_scanned=bytes_scanned,
        estimated_cost_usd=qcost.estimated_cost_usd,
        profile=profile or None,
        optimized=bool(strategy),
        strategy=strategy or None,
    )


def _run_bounded_sync(
    name: str, endpoint: str, sql: str, qid: str, started: float
) -> SyncQueryData:
    try:
        return run_bounded_sql(name, endpoint, sql, qid)
    except concurrent.futures.TimeoutError as exc:
        spark_client.interrupt(name, qid)
        record_history(qid, sql, name, 'failed', started)['error'] = (
            f'timed out after {QUERY_TIMEOUT_S}s'
        )
        raise HTTPException(
            status_code=HTTP_GATEWAY_TIMEOUT, detail=f'query timed out after {QUERY_TIMEOUT_S}s'
        ) from exc
    except Exception as exc:
        record_history(qid, sql, name, 'failed', started)
        raise HTTPException(status_code=400, detail=str(exc)) from exc


def execute_sync_query(name: str, warehouse: dict, sql: str) -> QueryResponse:
    """Run baseline SQL synchronously with bounded timeout and attach Spark UI DAG profile."""
    qid, started = query_id(sql), time.time()
    data = _run_bounded_sync(name, warehouse['endpoint'], sql, qid, started)
    profile = fetch_query_dag(warehouse, spark_client.session_id(name) or '')
    return record_sync_success(sql, name, data, profile)


def _execute_async_sql(qid: str, warehouse_name: str, sql: str) -> None:
    wh = store_warehouses.get_warehouse(warehouse_name)
    if not wh or wh['status'] != 'running':
        store_queries.update_query_status(qid, QueryStatus.FAILED, error='warehouse not running')
        return
    spark = spark_client.get_session(wh['endpoint'], warehouse_name)
    spark.addTag(qid)
    store_queries.update_query_status(qid, QueryStatus.RUNNING)
    started = time.time()
    df = spark.sql(sql)
    df.coalesce(1).write.mode('overwrite').parquet(
        f's3a://{config.QUERY_RESULTS_BUCKET}/queries/{qid}/'
    )
    duration_ms = int((time.time() - started) * MS_PER_SECOND)
    _store_async_done(qid, warehouse_name, wh, df.count(), duration_ms)


def _store_async_done(
    qid: str, warehouse_name: str, wh: dict, row_count: int, duration_ms: int
) -> None:
    sid = spark_client.session_id(warehouse_name) or ''
    bytes_scanned = extract_bytes_scanned(fetch_query_dag(wh, sid) if sid else {})
    qcost = query_cost(str(pick(wh, 'size', 'XS')), duration_ms)
    store_queries.update_query_status(
        qid,
        QueryStatus.DONE,
        s3_key=f'queries/{qid}/',
        row_count=row_count,
        duration_ms=duration_ms,
        compute_seconds=qcost.compute_seconds,
        bytes_scanned=bytes_scanned,
        estimated_cost_usd=qcost.estimated_cost_usd,
    )
    meters.accrue_query(
        warehouse_name, qid, qcost.compute_seconds, bytes_scanned, qcost.estimated_cost_usd
    )


def run_async_query(qid: str, warehouse_name: str, sql: str) -> None:
    """Execute SQL in background, write Parquet to S3, and update DDB status."""
    try:
        _execute_async_sql(qid, warehouse_name, sql)
    except Exception as exc:
        log.error('Async query %s failed: %s', qid, exc)
        store_queries.update_query_status(qid, QueryStatus.FAILED, error=str(exc)[:MAX_ERROR_LEN])
        raise
