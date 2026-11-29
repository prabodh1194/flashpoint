"""Shared in-process ephemeral state — the meters table is the durable source."""

import time
from collections import deque
from enum import StrEnum

MS_PER_SECOND = 1000
query_history: deque[dict] = deque(maxlen=500)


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
