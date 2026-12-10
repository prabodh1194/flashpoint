"""Deterministic pathological shard generators mirroring ETH, Polymarket, and JOB (#81)."""

import os
import shutil

import duckdb

TORTURE_DIR = '/tmp/flashpoint-torture'
ETH_TX_ROWS = 1_000_000
ETH_ROUTER_ROWS = 50_000
PM_TRADES_ROWS = 150_000
PM_WINDOWS_ROWS = 20_000
JOB_POST_ROWS = 300_000
JOB_DIM_ROWS = 30_000
BUCKET_SEC = 60

ETH_SEED_SQL = f"""
CREATE TABLE eth_routers AS
SELECT i AS addr_id,
       CASE WHEN i = 1 THEN '0xUSDT_ROUTER' WHEN i = 2 THEN '0xUNISWAP_V3' ELSE '0xADDR_' || i END AS label
FROM range(1, {ETH_ROUTER_ROWS} + 1) t(i);
CREATE TABLE eth_transfers AS
SELECT i AS tx_id,
       CASE WHEN (i % 100) < 40 THEN 1
            WHEN (i % 100) < 55 THEN 2
            WHEN (i % 100) = 99 THEN NULL
            ELSE ((i % ({ETH_ROUTER_ROWS} - 2)) + 3) END AS addr_id,
       ROUND(1.0 + ((i * 17) % 500), 2) AS usd_val
FROM range({ETH_TX_ROWS}) t(i);
"""

PM_SEED_SQL = f"""
CREATE TABLE pm_windows AS
SELECT i AS win_id,
       (i % 200) AS market_id,
       (i * 30) AS win_start,
       (i * 30) + 59 AS win_end,
       ROUND(0.10 + ((i % 80) / 100.0), 2) AS ref_price
FROM range({PM_WINDOWS_ROWS}) t(i);
CREATE TABLE pm_trades AS
SELECT i AS trade_id,
       (i % 200) AS market_id,
       ((i % {PM_WINDOWS_ROWS}) * 30) + (i % 55) AS ts,
       ROUND(5.0 + ((i * 13) % 250), 2) AS notional
FROM range({PM_TRADES_ROWS}) t(i);
"""

JOB_SEED_SQL = f"""
CREATE TABLE users AS SELECT i AS uid, (i % 20) AS tier FROM range({JOB_DIM_ROWS}) t(i);
CREATE TABLE tags AS SELECT (i % 500) AS tid, 'tag_' || (i % 500) AS tname FROM range(500) t(i);
CREATE TABLE badges AS SELECT i AS uid, (i % 5) AS bclass FROM range({JOB_DIM_ROWS}) t(i);
CREATE TABLE posts AS
SELECT i AS pid,
       CASE WHEN (i % 10) < 4 THEN 1 ELSE (i % {JOB_DIM_ROWS}) END AS uid,
       (i % 500) AS tid,
       (i % 100) AS score
FROM range({JOB_POST_ROWS}) t(i);
CREATE TABLE comments AS
SELECT i AS cid, (i % {JOB_POST_ROWS}) AS pid, (i % {JOB_DIM_ROWS}) AS uid
FROM range({JOB_POST_ROWS}) t(i);
CREATE TABLE votes AS
SELECT i AS vid, (i % {JOB_POST_ROWS}) AS pid, (i % 3) AS vtype
FROM range({JOB_POST_ROWS}) t(i);
"""

EXPORT_TABLES = [
    'eth_routers',
    'eth_transfers',
    'pm_windows',
    'pm_trades',
    'users',
    'tags',
    'badges',
    'posts',
    'comments',
    'votes',
]


def _export_all(con: duckdb.DuckDBPyConnection) -> None:
    for name in EXPORT_TABLES:
        path = f'{TORTURE_DIR}/{name}.parquet'
        con.execute(f"COPY {name} TO '{path}' (FORMAT PARQUET, COMPRESSION ZSTD)")


def seed_torture_shards() -> str:
    """Materialize all local torture Parquet shards under TORTURE_DIR."""
    shutil.rmtree(TORTURE_DIR, ignore_errors=True)
    os.makedirs(TORTURE_DIR, exist_ok=True)
    con = duckdb.connect(':memory:')
    con.execute(ETH_SEED_SQL)
    con.execute(PM_SEED_SQL)
    con.execute(JOB_SEED_SQL)
    _export_all(con)
    con.close()
    return TORTURE_DIR
