"""Execute stock Spark vs Flashpoint rewrites on local pathological torture shards (#81)."""

from dataclasses import dataclass

from local_spark import build_local_spark, run_timed_spark_sql
from pyspark.sql import SparkSession
from torture_suite.datasets import BUCKET_SEC, EXPORT_TABLES

SPARK_PARTITIONS = 16

ETH_STOCK_SQL = """
SELECT r.label, COUNT(*) AS tx_cnt, ROUND(SUM(t.usd_val), 2) AS vol
FROM eth_transfers t
JOIN eth_routers r ON t.addr_id = r.addr_id
GROUP BY r.label
ORDER BY tx_cnt DESC, r.label ASC
LIMIT 10
"""

# Trap 2 fix: LEFT ANTI JOIN (NULL-safe) + final aggregation strictly above UNION ALL.
ETH_SPLITJOIN_SQL = """
WITH hot_keys AS (
  SELECT addr_id FROM eth_transfers WHERE addr_id IS NOT NULL
  GROUP BY addr_id HAVING COUNT(*) > 50000
),
heavy_rows AS (
  SELECT /*+ BROADCAST(r) */ r.label, t.usd_val
  FROM eth_transfers t
  JOIN hot_keys h ON t.addr_id = h.addr_id
  JOIN eth_routers r ON t.addr_id = r.addr_id
),
light_rows AS (
  SELECT r.label, t.usd_val
  FROM eth_transfers t
  LEFT ANTI JOIN hot_keys h ON t.addr_id <=> h.addr_id
  JOIN eth_routers r ON t.addr_id = r.addr_id
),
combined AS (
  SELECT label, usd_val FROM heavy_rows
  UNION ALL
  SELECT label, usd_val FROM light_rows
)
SELECT label, COUNT(*) AS tx_cnt, ROUND(SUM(usd_val), 2) AS vol
FROM combined
GROUP BY label
ORDER BY tx_cnt DESC, label ASC
LIMIT 10
"""

PM_STOCK_SQL = """
SELECT t.market_id, COUNT(*) AS hits, ROUND(SUM(t.notional * w.ref_price), 2) AS val
FROM pm_trades t
JOIN pm_windows w
  ON t.market_id = w.market_id AND t.ts BETWEEN w.win_start AND w.win_end
GROUP BY t.market_id
ORDER BY t.market_id
LIMIT 15
"""

PM_BUCKET_SQL = (
    f'WITH w_bkt AS (SELECT market_id, win_start, win_end, ref_price, '
    f'EXPLODE(SEQUENCE(CAST(FLOOR(win_start / {BUCKET_SEC}) AS BIGINT), '
    f'CAST(FLOOR(win_end / {BUCKET_SEC}) AS BIGINT))) AS bkt FROM pm_windows), '
    f't_bkt AS (SELECT market_id, ts, notional, CAST(FLOOR(ts / {BUCKET_SEC}) AS BIGINT) AS bkt FROM pm_trades) '
    f'SELECT t.market_id, COUNT(*) AS hits, ROUND(SUM(t.notional * w.ref_price), 2) AS val '
    f'FROM t_bkt t JOIN w_bkt w ON t.market_id = w.market_id AND t.bkt = w.bkt '
    f'AND t.ts BETWEEN w.win_start AND w.win_end GROUP BY t.market_id ORDER BY t.market_id LIMIT 15'
)

JOB_STOCK_SQL = """
SELECT u.tier, tg.tname, COUNT(*) AS cnt
FROM posts p
JOIN users u ON p.uid = u.uid
JOIN tags tg ON p.tid = tg.tid
JOIN badges b ON p.uid = b.uid
JOIN comments c ON p.pid = c.pid
JOIN votes v ON p.pid = v.pid
WHERE p.score >= 80 AND b.bclass = 1 AND v.vtype = 1
GROUP BY u.tier, tg.tname
ORDER BY cnt DESC, u.tier, tg.tname
LIMIT 15
"""

JOB_SEMIJOIN_SQL = """
WITH filt_users AS (
  SELECT /*+ BROADCAST(b) */ u.uid, u.tier
  FROM users u JOIN badges b ON u.uid = b.uid WHERE b.bclass = 1
),
filt_posts AS (
  SELECT /*+ BROADCAST(u) */ p.pid, u.tier, p.tid
  FROM posts p JOIN filt_users u ON p.uid = u.uid WHERE p.score >= 80
),
v_cnt AS (
  SELECT pid, COUNT(*) AS vc FROM votes WHERE vtype = 1 GROUP BY pid
),
c_cnt AS (
  SELECT pid, COUNT(*) AS cc FROM comments GROUP BY pid
)
SELECT /*+ BROADCAST(tg) */ fp.tier, tg.tname, SUM(v.vc * c.cc) AS cnt
FROM filt_posts fp
JOIN tags tg ON fp.tid = tg.tid
JOIN v_cnt v ON fp.pid = v.pid
JOIN c_cnt c ON fp.pid = c.pid
GROUP BY fp.tier, tg.tname
ORDER BY cnt DESC, fp.tier, tg.tname
LIMIT 15
"""


@dataclass(frozen=True, kw_only=True)
class TortureCase:
    name: str
    pattern: str
    stock_sql: str
    opt_sql: str


@dataclass(frozen=True, kw_only=True)
class TortureResult:
    name: str
    pattern: str
    stock_ms: float
    opt_ms: float
    speedup_x: float
    stock_sha: str
    opt_sha: str


CASES = [
    TortureCase(name='ETH Router Skew (1M x 50K, NULLs)', pattern='NULL-safe SplitJoin', stock_sql=ETH_STOCK_SQL, opt_sql=ETH_SPLITJOIN_SQL),
    TortureCase(name='Polymarket Trade x Book (150K x 20K)', pattern='RangeBucket Equi-Join', stock_sql=PM_STOCK_SQL, opt_sql=PM_BUCKET_SQL),
    TortureCase(name='JOB/SO 6-Way Graph (300K x 5 dims)', pattern='Yannakakis Semi-Join + Pre-Agg', stock_sql=JOB_STOCK_SQL, opt_sql=JOB_SEMIJOIN_SQL),
]


def _register_views(spark: SparkSession, data_dir: str) -> None:
    for name in EXPORT_TABLES:
        spark.read.parquet(f'{data_dir}/{name}.parquet').createOrReplaceTempView(name)


def _run_case(spark: SparkSession, case: TortureCase) -> TortureResult:
    stock = run_timed_spark_sql(spark, case.stock_sql)
    opt = run_timed_spark_sql(spark, case.opt_sql)
    if stock.sha != opt.sha:
        raise RuntimeError(f'Parity mismatch on {case.name}: stock={stock.sha} opt={opt.sha}')
    return TortureResult(
        name=case.name,
        pattern=case.pattern,
        stock_ms=stock.elapsed_ms,
        opt_ms=opt.elapsed_ms,
        speedup_x=round(stock.elapsed_ms / opt.elapsed_ms, 2),
        stock_sha=stock.sha,
        opt_sha=opt.sha,
    )


def run_torture_suite(data_dir: str) -> list[TortureResult]:
    """Execute all pathological local torture cases and assert SHA-256 parity."""
    spark = build_local_spark(
        'fp-torture-suite',
        SPARK_PARTITIONS,
        {'spark.sql.autoBroadcastJoinThreshold': '-1'},
    )
    _register_views(spark, data_dir)
    results = [_run_case(spark, case) for case in CASES]
    spark.stop()
    return results
