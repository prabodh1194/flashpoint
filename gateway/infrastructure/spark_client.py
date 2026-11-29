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
