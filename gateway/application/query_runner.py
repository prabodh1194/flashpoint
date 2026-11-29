"""Sync and async Spark Connect query execution, ID hashing, and DAG attachment."""

import concurrent.futures
import hashlib
import logging
import time
from dataclasses import dataclass

import boto3
from fastapi import HTTPException

import config
from domain.models import QueryResponse, pick
from domain.state import QueryStatus, record_history
from infrastructure import dag_client, spark_client, store_queries, store_warehouses

log = logging.getLogger(__name__)
s3 = boto3.client('s3', region_name=config.REGION)

QUERY_ID_HEX_LEN = 16
MS_PER_SECOND = 1000
MAX_ERROR_LEN = 1000
HTTP_GATEWAY_TIMEOUT = 504
QUERY_TIMEOUT_S = config.QUERY_TIMEOUT_S


@dataclass(frozen=True, kw_only=True)
class SyncQueryData:
    columns: list[str]
    rows: list[list[str]]
    duration_ms: int


def query_id(sql: str) -> str:
    normalized = ' '.join(sql.strip().lower().split())
    return hashlib.sha256(normalized.encode()).hexdigest()[:QUERY_ID_HEX_LEN]


def async_query_id(sql: str, warehouse_name: str) -> str:
    """Stable ID: same (sql + warehouse snapshot) yields the same qid for cache hits."""
    wh = store_warehouses.get_warehouse(warehouse_name)
    created = str(pick(wh, 'created_at', '')) if wh else ''
    payload = ' '.join(sql.strip().lower().split()) + created
    return hashlib.sha256(payload.encode()).hexdigest()[:QUERY_ID_HEX_LEN]


def fetch_query_dag(warehouse: dict, sid: str) -> dict:
    app_id = pick(warehouse, 'app_id', '') or ''
    result = dag_client.fetch_query_dag_by_session(warehouse['task_ip'], sid, app_id)
    resolved = dag_client.resolve_app_id(warehouse['task_ip'])
    if resolved:
        warehouse['app_id'] = resolved
    return result


def _collect_rows(spark, sql: str, qid: str) -> SyncQueryData:
    spark.addTag(qid)
    started = time.time()
    df = spark.sql(sql)
    collected = df.collect()
    duration_ms = int((time.time() - started) * MS_PER_SECOND)
    rows = [[str(val) for val in row] for row in collected]
    return SyncQueryData(columns=list(df.columns), rows=rows, duration_ms=duration_ms)


def _record_sync_success(
    qid: str, sql: str, name: str, started: float, data: SyncQueryData, profile: dict
) -> None:
    if profile:
        profile['duration_ms'] = data.duration_ms
    entry = record_history(qid, sql, name, 'success', started)
    entry['duration_ms'] = data.duration_ms
    entry['row_count'] = len(data.rows)
    entry['profile'] = profile or None
    log.info(
        'Query %s on warehouse %s: %dms, %d rows\n%s',
        qid,
        name,
        data.duration_ms,
        len(data.rows),
        sql,
    )


def _run_bounded_sync(
    name: str, endpoint: str, sql: str, qid: str, started: float
) -> SyncQueryData:
    spark = spark_client.get_session(endpoint, name)
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    future = pool.submit(_collect_rows, spark, sql, qid)
    pool.shutdown(wait=False)
    try:
        return future.result(timeout=QUERY_TIMEOUT_S)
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
    """Run SQL on a bounded worker thread; interrupt Spark and return 504 on timeout."""
    qid = query_id(sql)
    started = time.time()
    data = _run_bounded_sync(name, warehouse['endpoint'], sql, qid, started)
    sid = spark_client.session_id(name)
    profile = fetch_query_dag(warehouse, sid) if sid else {}
    _record_sync_success(qid, sql, name, started, data, profile)
    return QueryResponse(
        query_id=qid,
        columns=data.columns,
        rows=data.rows,
        duration_ms=data.duration_ms,
        row_count=len(data.rows),
        profile=profile or None,
    )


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
    s3_key = f'queries/{qid}/'
    df.coalesce(1).write.mode('overwrite').parquet(f's3a://{config.QUERY_RESULTS_BUCKET}/{s3_key}')
    duration_ms = int((time.time() - started) * MS_PER_SECOND)
    store_queries.update_query_status(
        qid, QueryStatus.DONE, s3_key=s3_key, row_count=df.count(), duration_ms=duration_ms
    )


def run_async_query(qid: str, warehouse_name: str, sql: str) -> None:
    """Execute SQL in background, write Parquet to S3, and update DDB status."""
    try:
        _execute_async_sql(qid, warehouse_name, sql)
    except Exception as exc:
        log.error('Async query %s failed: %s', qid, exc)
        store_queries.update_query_status(qid, QueryStatus.FAILED, error=str(exc)[:MAX_ERROR_LEN])
        raise
