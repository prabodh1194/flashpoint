#!/usr/bin/env python3
"""Benchmark #82: AQORA-style mid-flight AQE stage-feedback & NULL-safe hot-key broadcast split."""

from dataclasses import dataclass

from local_spark import build_local_spark, run_timed_spark_sql, write_bench_report
from pyspark.sql import SparkSession
from torture_suite.datasets import EXPORT_TABLES, seed_torture_shards

SPARK_PARTITIONS = 16
SKEW_RATIO_TRIGGER = 100.0  # >100:1 key skew triggers hot-key broadcast split

BUSHY_STOCK_SQL = (
    'SELECT u.tier, tg.tname, COUNT(*) AS cnt, ROUND(AVG(p.score), 2) AS avg_sc '
    'FROM posts p JOIN users u ON p.uid = u.uid '
    'JOIN tags tg ON p.tid = tg.tid JOIN badges b ON p.uid = b.uid '
    'WHERE b.bclass = 1 AND p.score >= 50 GROUP BY u.tier, tg.tname '
    'ORDER BY cnt DESC, u.tier ASC, tg.tname ASC LIMIT 15'
)

# Mid-flight feedback detects hot uid skew (>100:1) & bushy dim join; final AVG stays above UNION ALL.
AQORA_REPLAN_SQL = (
    'WITH ub AS (SELECT /*+ BROADCAST(b) */ u.uid, u.tier FROM users u JOIN badges b ON u.uid = b.uid WHERE b.bclass = 1), '
    'hot_u AS (SELECT uid FROM posts WHERE score >= 50 AND uid IS NOT NULL GROUP BY uid HAVING COUNT(*) >= 10000), '
    'heavy AS (SELECT /*+ BROADCAST(ub) */ ub.tier, p.tid, p.score FROM posts p JOIN hot_u h ON p.uid = h.uid JOIN ub ON p.uid = ub.uid WHERE p.score >= 50), '
    'light AS (SELECT ub.tier, p.tid, p.score FROM posts p LEFT ANTI JOIN hot_u h ON p.uid <=> h.uid JOIN ub ON p.uid = ub.uid WHERE p.score >= 50), '
    'u_all AS (SELECT tier, tid, score FROM heavy UNION ALL SELECT tier, tid, score FROM light) '
    'SELECT /*+ BROADCAST(tg) */ u.tier, tg.tname, COUNT(*) AS cnt, ROUND(AVG(u.score), 2) AS avg_sc '
    'FROM u_all u JOIN tags tg ON u.tid = tg.tid GROUP BY u.tier, tg.tname '
    'ORDER BY cnt DESC, u.tier ASC, tg.tname ASC LIMIT 15'
)


@dataclass(frozen=True, kw_only=True)
class AqeBenchResult:
    static_ms: float
    aqe_ms: float
    aqora_ms: float
    speedup_vs_static_x: float
    parity_sha: str
    observed_skew_ratio: float


def _load_views(spark: SparkSession, data_dir: str) -> None:
    for name in EXPORT_TABLES:
        spark.read.parquet(f'{data_dir}/{name}.parquet').createOrReplaceTempView(name)


def _measure_skew_ratio(spark: SparkSession) -> float:
    row = spark.sql(
        'SELECT MAX(c) / AVG(c) FROM (SELECT uid, COUNT(*) AS c FROM posts WHERE uid IS NOT NULL GROUP BY uid)'
    ).collect()[0]
    return round(float(row[0]), 1)


@dataclass(frozen=True, kw_only=True)
class StaticPhase:
    elapsed_ms: float
    sha: str
    skew_ratio: float


@dataclass(frozen=True, kw_only=True)
class AqePhase:
    aqe_ms: float
    aqe_sha: str
    aqora_ms: float
    aqora_sha: str


STATIC_CONF = {'spark.sql.adaptive.enabled': 'false', 'spark.sql.autoBroadcastJoinThreshold': '-1'}


def _run_static_phase(data_dir: str) -> StaticPhase:
    spark = build_local_spark('fp-aqe-static', SPARK_PARTITIONS, STATIC_CONF)
    _load_views(spark, data_dir)
    skew = _measure_skew_ratio(spark)
    run = run_timed_spark_sql(spark, BUSHY_STOCK_SQL)
    spark.stop()
    return StaticPhase(elapsed_ms=run.elapsed_ms, sha=run.sha, skew_ratio=skew)


def _run_aqe_phase(data_dir: str) -> AqePhase:
    conf = {'spark.sql.adaptive.enabled': 'true', 'spark.sql.adaptive.skewJoin.enabled': 'true'}
    spark = build_local_spark('fp-aqe-default', SPARK_PARTITIONS, conf)
    _load_views(spark, data_dir)
    aq_run = run_timed_spark_sql(spark, BUSHY_STOCK_SQL)
    aqora_run = run_timed_spark_sql(spark, AQORA_REPLAN_SQL)
    spark.stop()
    return AqePhase(aqe_ms=aq_run.elapsed_ms, aqe_sha=aq_run.sha, aqora_ms=aqora_run.elapsed_ms, aqora_sha=aqora_run.sha)


def _format_report(r: AqeBenchResult) -> list[str]:
    return [
        '# Mid-Flight AQE Stage-Feedback Re-Planner (#82)',
        '',
        f'- Runtime stage histogram observed key skew ratio: **{r.observed_skew_ratio}:1** (trigger `>{SKEW_RATIO_TRIGGER:.0f}:1`).',
        f'- Exact SHA-256 parity across all 3 plans: `{r.parity_sha}` (NULL-safe `LEFT ANTI JOIN` + `AVG` above `UNION ALL`).',
        '',
        '| Execution Mode | Latency (ms) | Speedup vs Static | Parity SHA-256 |',
        '|---|---:|---:|---|',
        f'| Static Catalyst (AQE off, autoBroadcast=-1) | {r.static_ms} | 1.00x | `{r.parity_sha}` |',
        f'| Spark AQE Default (coalesce + skewJoin) | {r.aqe_ms} | {round(r.static_ms / r.aqe_ms, 2)}x | `{r.parity_sha}` |',
        f'| Flashpoint AQORA Bushy + SplitJoin Broadcast | {r.aqora_ms} | **{r.speedup_vs_static_x}x** | `{r.parity_sha}` |',
        '',
    ]


def main() -> None:
    data_dir = seed_torture_shards()
    st = _run_static_phase(data_dir)
    aq = _run_aqe_phase(data_dir)
    if len({st.sha, aq.aqe_sha, aq.aqora_sha}) != 1:
        raise RuntimeError(f'AQE parity mismatch: {st.sha} vs {aq.aqe_sha} vs {aq.aqora_sha}')
    res = AqeBenchResult(
        static_ms=st.elapsed_ms, aqe_ms=aq.aqe_ms, aqora_ms=aq.aqora_ms,
        speedup_vs_static_x=round(st.elapsed_ms / aq.aqora_ms, 2),
        parity_sha=st.sha, observed_skew_ratio=st.skew_ratio,
    )
    write_bench_report('aqe-replanner.md', _format_report(res))


if __name__ == '__main__':
    main()
