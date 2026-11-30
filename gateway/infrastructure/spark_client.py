"""Spark Connect client cache — one SparkSession per warehouse name."""

import logging

from pyspark.sql import SparkSession

log = logging.getLogger(__name__)

_cache: dict[str, SparkSession] = {}


def get_session(endpoint: str, name: str) -> SparkSession:
    if name not in _cache:
        _cache[name] = SparkSession.builder.remote(endpoint).getOrCreate()
    return _cache[name]


def drop(name: str) -> None:
    if name not in _cache:
        return
    spark = _cache.pop(name)
    try:
        spark.stop()
    except Exception as exc:  # code-guard: keep
        log.warning('Failed to stop SparkSession for %s: %s', name, exc)


def session_id(name: str) -> str:
    if name not in _cache:
        return ''
    spark = _cache[name]
    sid = spark.session_id  # ty: ignore[unresolved-attribute]
    return str(sid) if sid else ''


def interrupt(name: str, qid: str = '') -> None:
    if name not in _cache:
        return
    spark = _cache[name]
    try:
        if qid:
            spark.interruptTag(qid)
        else:
            spark.interruptAll()
    except Exception as exc:  # code-guard: keep
        log.warning('Failed to interrupt query for %s: %s', name, exc)


def read_explain(endpoint: str, name: str, sql: str) -> str:
    spark = get_session(endpoint, name)
    try:
        rows = spark.sql(f'EXPLAIN FORMATTED {sql}').collect()
        return str(rows[0][0]) if rows else ''
    except Exception as exc:  # code-guard: keep
        log.warning('EXPLAIN FORMATTED failed: %s', exc)
        return ''


_NUMERIC_FLASHPOINT_CONFS = frozenset(
    {'spark.flashpoint.tightShufflePartitions', 'spark.flashpoint.runtimeBroadcastMb'}
)


def _get_or_reset_val(spark, key: str) -> str:
    try:
        return str(spark.conf.get(key))
    except Exception:  # code-guard: keep
        if key in _NUMERIC_FLASHPOINT_CONFS:
            return '0'
        return 'false' if key.startswith('spark.flashpoint.') else ''


def _apply_one_conf(spark, key: str, val: str) -> str:
    old = _get_or_reset_val(spark, key)
    spark.conf.set(key, val)
    return old


def apply_conf(endpoint: str, name: str, spark_conf: dict[str, str]) -> dict[str, str]:
    spark = get_session(endpoint, name)
    return {key: _apply_one_conf(spark, key, val) for key, val in spark_conf.items()}


def _restore_one_conf(spark, key: str, old_val: str) -> None:
    try:
        if old_val:
            spark.conf.set(key, old_val)
        else:
            spark.conf.unset(key)
    except Exception as exc:  # code-guard: keep
        log.debug('Failed resetting conf %s: %s', key, exc)


def restore_conf(endpoint: str, name: str, previous: dict[str, str]) -> None:
    spark = get_session(endpoint, name)
    for key, old_val in previous.items():
        _restore_one_conf(spark, key, old_val)
