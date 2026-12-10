"""Local $0 DuckDB FDN mock, Arrow vs row fetch, Vortex vs Parquet, and Spark parity (#80)."""

import importlib.util
import os
import shutil
import time
from dataclasses import dataclass

import adbc_driver_manager.dbapi as adbc_dbapi
import duckdb
from local_spark import digest_rows, run_parquet_views_sql

SIM_DIR = '/tmp/flashpoint-fdn-sim'
DB_PATH = f'{SIM_DIR}/fdn_source.duckdb'
ORDER_ROWS = 2_000_000
CUSTOMER_ROWS = 200_000
DELTA_ROWS = 100_000
MAX_DAY = 30
DELTA_DAY = 31
SPARK_PARTITIONS = 8
MS_PER_S = 1000.0
BYTES_PER_MB = 1_048_576.0

SEED_CUSTOMERS_SQL = (
    f'CREATE TABLE customers AS SELECT i AS customer_id, '
    f"CASE (i % 5) WHEN 0 THEN 'us-east' WHEN 1 THEN 'us-west' "
    f"WHEN 2 THEN 'eu-west' WHEN 3 THEN 'ap-south' ELSE 'ap-east' END AS region "
    f'FROM range({CUSTOMER_ROWS}) t(i)'
)
SEED_ORDERS_SQL = (
    f'CREATE TABLE orders AS SELECT i AS order_id, CAST(i % {CUSTOMER_ROWS} AS BIGINT) AS customer_id, '
    f'CAST((i % {MAX_DAY}) + 1 AS INT) AS order_day, '
    f'ROUND(10.0 + ((i * 37) % 190), 2) AS amount FROM range({ORDER_ROWS}) t(i)'
)
DELTA_INSERT_SQL = (
    f'INSERT INTO orders SELECT {ORDER_ROWS} + i AS order_id, '
    f'CAST(i % {CUSTOMER_ROWS} AS BIGINT) AS customer_id, {DELTA_DAY} AS order_day, '
    f'ROUND(25.0 + ((i * 19) % 150), 2) AS amount FROM range({DELTA_ROWS}) t(i)'
)
PRUNED_SLICE_SQL = 'SELECT customer_id, order_day, amount FROM orders WHERE order_day BETWEEN 15 AND 30 AND amount > 20.0'
FDN_JOIN_SQL = (
    'SELECT c.region, COUNT(*) AS cnt, ROUND(SUM(o.amount), 2) AS rev '
    'FROM {orders} o JOIN {customers} c ON o.customer_id = c.customer_id '
    'WHERE o.order_day >= 15 AND o.amount > 20.0 GROUP BY c.region ORDER BY c.region'
)


@dataclass(frozen=True, kw_only=True)
class TransferTiming:
    arrow_ms: float
    row_ms: float
    rows: int


@dataclass(frozen=True, kw_only=True)
class AdbcTiming:
    adbc_ms: float
    rows: int


@dataclass(frozen=True, kw_only=True)
class SliceExport:
    orders_pq: str
    cust_pq: str
    size_mb: float


@dataclass(frozen=True, kw_only=True)
class ScanRun:
    elapsed_ms: float
    size_mb: float
    sha: str


@dataclass(frozen=True, kw_only=True)
class DeltaCheck:
    baseline_sha: str
    inbox_sha: str


@dataclass(frozen=True, kw_only=True)
class LocalFdnMetrics:
    adbc_fetch_ms: float
    adbc_speedup_x: float
    adbc_rows: int
    arrow_fetch_ms: float
    row_fetch_ms: float
    arrow_speedup_x: float
    parquet_scan_ms: float
    parquet_mb: float
    vortex_scan_ms: float
    vortex_mb: float
    spark_scan_ms: float
    baseline_sha: str
    parquet_sha: str
    vortex_sha: str
    spark_sha: str
    delta_baseline_sha: str
    delta_inbox_sha: str


def _bench_transfer(con: duckdb.DuckDBPyConnection) -> TransferTiming:
    t0 = time.perf_counter()
    tbl = con.sql(PRUNED_SLICE_SQL).to_arrow_table()
    arrow_ms = round((time.perf_counter() - t0) * MS_PER_S, 1)
    t1 = time.perf_counter()
    rows = con.execute(PRUNED_SLICE_SQL).fetchall()
    row_ms = round((time.perf_counter() - t1) * MS_PER_S, 1)
    if tbl.num_rows != len(rows):
        raise RuntimeError(f'Row count mismatch: arrow={tbl.num_rows} rows={len(rows)}')
    return TransferTiming(arrow_ms=arrow_ms, row_ms=row_ms, rows=len(rows))


def _find_duckdb_so() -> str:
    spec = importlib.util.find_spec('_duckdb')
    if spec is not None and spec.origin:
        return spec.origin
    pkg_dir = os.path.dirname(duckdb.__file__)
    for fname in os.listdir(pkg_dir):
        if fname.endswith('.so') or fname.endswith('.dylib'):
            return os.path.join(pkg_dir, fname)
    raise RuntimeError(f'Unable to locate DuckDB native shared library in {pkg_dir}')


def _bench_adbc_stream(db_path: str) -> AdbcTiming:
    driver = _find_duckdb_so()
    t0 = time.perf_counter()
    with (
        adbc_dbapi.connect(driver=driver, entrypoint='duckdb_adbc_init', db_kwargs={'path': db_path}) as conn,
        conn.cursor() as cur,
    ):
        cur.execute(PRUNED_SLICE_SQL)
        tbl = cur.fetch_arrow_table()
    adbc_ms = round((time.perf_counter() - t0) * MS_PER_S, 1)
    return AdbcTiming(adbc_ms=adbc_ms, rows=tbl.num_rows)


def _export_parquet_inbox(con: duckdb.DuckDBPyConnection) -> SliceExport:
    orders_pq = f'{SIM_DIR}/orders_slice.parquet'
    cust_pq = f'{SIM_DIR}/customers.parquet'
    con.execute(f"COPY (SELECT customer_id, order_day, amount FROM orders WHERE order_day >= 15) TO '{orders_pq}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    con.execute(f"COPY customers TO '{cust_pq}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    size_mb = round(os.path.getsize(orders_pq) / BYTES_PER_MB, 2)
    return SliceExport(orders_pq=orders_pq, cust_pq=cust_pq, size_mb=size_mb)


def _bench_duckdb_scan(con: duckdb.DuckDBPyConnection, orders_expr: str, cust_pq: str, size_mb: float) -> ScanRun:
    sql = FDN_JOIN_SQL.format(orders=orders_expr, customers=f"read_parquet('{cust_pq}')")
    t0 = time.perf_counter()
    rows = con.execute(sql).fetchall()
    elapsed_ms = round((time.perf_counter() - t0) * MS_PER_S, 1)
    return ScanRun(elapsed_ms=elapsed_ms, size_mb=size_mb, sha=digest_rows(rows))


def _bench_vortex(con: duckdb.DuckDBPyConnection, cust_pq: str) -> ScanRun:
    vortex_path = f'{SIM_DIR}/orders_slice.vortex'
    con.execute('INSTALL vortex; LOAD vortex;')
    con.execute(f"COPY (SELECT customer_id, order_day, amount FROM orders WHERE order_day >= 15) TO '{vortex_path}' (FORMAT VORTEX)")
    size_mb = round(os.path.getsize(vortex_path) / BYTES_PER_MB, 2)
    return _bench_duckdb_scan(con, f"read_vortex('{vortex_path}')", cust_pq, size_mb)


def _bench_spark_parquet(exp: SliceExport) -> ScanRun:
    views = {'orders_pq': exp.orders_pq, 'customers_pq': exp.cust_pq}
    sql = FDN_JOIN_SQL.format(orders='orders_pq', customers='customers_pq')
    run = run_parquet_views_sql('fp-local-fdn-sim', SPARK_PARTITIONS, views, sql)
    return ScanRun(elapsed_ms=run.elapsed_ms, size_mb=exp.size_mb, sha=run.sha)


def _bench_differential_delta(con: duckdb.DuckDBPyConnection, exp: SliceExport) -> DeltaCheck:
    delta_pq = f'{SIM_DIR}/orders_delta_d{DELTA_DAY}.parquet'
    con.execute(DELTA_INSERT_SQL)
    con.execute(f"COPY (SELECT customer_id, order_day, amount FROM orders WHERE order_day = {DELTA_DAY}) TO '{delta_pq}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    base_rows = con.execute(FDN_JOIN_SQL.format(orders='orders', customers='customers')).fetchall()
    inbox_src = f"read_parquet(['{exp.orders_pq}', '{delta_pq}'])"
    inbox_rows = con.execute(FDN_JOIN_SQL.format(orders=inbox_src, customers=f"read_parquet('{exp.cust_pq}')")).fetchall()
    return DeltaCheck(baseline_sha=digest_rows(base_rows), inbox_sha=digest_rows(inbox_rows))


def _init_fdn_db() -> duckdb.DuckDBPyConnection:
    shutil.rmtree(SIM_DIR, ignore_errors=True)
    os.makedirs(SIM_DIR, exist_ok=True)
    con = duckdb.connect(DB_PATH)
    con.execute(SEED_CUSTOMERS_SQL)
    con.execute(SEED_ORDERS_SQL)
    return con


def run_local_fdn_sim() -> LocalFdnMetrics:
    """Run local DuckDB FDN mock, Arrow ADBC/Parquet/Vortex/Spark timings, and delta parity."""
    con = _init_fdn_db()
    base_sha = digest_rows(con.execute(FDN_JOIN_SQL.format(orders='orders', customers='customers')).fetchall())
    xfer, exp = _bench_transfer(con), _export_parquet_inbox(con)
    pq = _bench_duckdb_scan(con, f"read_parquet('{exp.orders_pq}')", exp.cust_pq, exp.size_mb)
    vx, sp, delta = _bench_vortex(con, exp.cust_pq), _bench_spark_parquet(exp), _bench_differential_delta(con, exp)
    con.close()
    adbc = _bench_adbc_stream(DB_PATH)
    if adbc.rows != xfer.rows:
        raise RuntimeError(f'ADBC row mismatch: adbc={adbc.rows} expected={xfer.rows}')
    return LocalFdnMetrics(
        adbc_fetch_ms=adbc.adbc_ms, adbc_speedup_x=round(xfer.row_ms / adbc.adbc_ms, 1), adbc_rows=adbc.rows,
        arrow_fetch_ms=xfer.arrow_ms, row_fetch_ms=xfer.row_ms, arrow_speedup_x=round(xfer.row_ms / xfer.arrow_ms, 1),
        parquet_scan_ms=pq.elapsed_ms, parquet_mb=pq.size_mb, vortex_scan_ms=vx.elapsed_ms, vortex_mb=vx.size_mb,
        spark_scan_ms=sp.elapsed_ms, baseline_sha=base_sha, parquet_sha=pq.sha, vortex_sha=vx.sha,
        spark_sha=sp.sha, delta_baseline_sha=delta.baseline_sha, delta_inbox_sha=delta.inbox_sha,
    )
