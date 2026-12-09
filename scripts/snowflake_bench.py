#!/usr/bin/env python3
"""Snowflake GCP comparison harness (#69): native COPY INTO, cold/warm timings & SHA."""

import argparse
import base64
import hashlib
import importlib
import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, suppress

from cloud_guard import require_cloud_spend

GCS_BASE_DEFAULT = 'gs://flashpoint-dev-query-results-gen-lang-client-0006564151'
MIB_BYTES = 1048576.0
BURST_DAY_MOD = 12
SHA_HEX_LEN = 12
WH_SET_SIZE_FMT = "ALTER WAREHOUSE {wh} SET WAREHOUSE_SIZE = '{sz}'"
QUERY_HIST_SQL = (
    'SELECT TOTAL_ELAPSED_TIME, EXECUTION_TIME, BYTES_SCANNED, '
    'BYTES_SPILLED_TO_LOCAL_STORAGE, BYTES_SPILLED_TO_REMOTE_STORAGE, '
    'PERCENTAGE_SCANNED_FROM_CACHE '
    'FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY()) '
    'WHERE QUERY_ID = %s LIMIT 1'
)

DDL_SETUP = """
CREATE OR REPLACE DATABASE FLASHPOINT_BENCH;
CREATE OR REPLACE SCHEMA FLASHPOINT_BENCH.PUBLIC;
CREATE OR REPLACE FILE FORMAT PARQUET_FMT TYPE = PARQUET;
CREATE OR REPLACE FILE FORMAT CSV_FMT TYPE = CSV SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"';
"""

COPY_STATEMENTS = [
    (
        'fhvhv',
        """
        CREATE OR REPLACE TABLE fhvhv (
            hvfhs_license_num STRING, dispatching_base_num STRING, originating_base_num STRING,
            request_datetime TIMESTAMP_NTZ, on_scene_datetime TIMESTAMP_NTZ,
            pickup_datetime TIMESTAMP_NTZ, dropoff_datetime TIMESTAMP_NTZ,
            PULocationID NUMBER(38,0), DOLocationID NUMBER(38,0),
            trip_miles FLOAT, trip_time NUMBER(38,0),
            base_passenger_fare FLOAT, tolls FLOAT, bcf FLOAT, sales_tax FLOAT,
            congestion_surcharge FLOAT, airport_fee FLOAT, tips FLOAT,
            driver_pay FLOAT, shared_request_flag STRING, shared_match_flag STRING,
            access_a_ride_flag STRING, wav_request_flag STRING, wav_match_flag STRING
        );
        COPY INTO fhvhv FROM '@{stage}/bench-mega/fhvhv/'
        FILE_FORMAT = (FORMAT_NAME = PARQUET_FMT) MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
        """,
    ),
    (
        'yellow',
        """
        CREATE OR REPLACE TABLE yellow (
            VendorID NUMBER(38,0), tpep_pickup_datetime TIMESTAMP_NTZ,
            tpep_dropoff_datetime TIMESTAMP_NTZ, passenger_count FLOAT,
            trip_distance FLOAT, RatecodeID FLOAT, store_and_fwd_flag STRING,
            PULocationID NUMBER(38,0), DOLocationID NUMBER(38,0),
            payment_type NUMBER(38,0), fare_amount FLOAT, extra FLOAT,
            mta_tax FLOAT, tip_amount FLOAT, tolls_amount FLOAT,
            improvement_surcharge FLOAT, total_amount FLOAT,
            congestion_surcharge FLOAT, Airport_fee FLOAT
        );
        COPY INTO yellow FROM '@{stage}/bench-mega/yellow/'
        FILE_FORMAT = (FORMAT_NAME = PARQUET_FMT) MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
        """,
    ),
    (
        'zones',
        """
        CREATE OR REPLACE TABLE zones (
            LocationID NUMBER(38,0), Borough STRING, Zone STRING, service_zone STRING
        );
        COPY INTO zones FROM '@{stage}/bench-mega/taxi_zone_lookup.csv'
        FILE_FORMAT = (FORMAT_NAME = CSV_FMT);
        """,
    ),
]

SQL_CORRIDOR_280M = """
WITH yellow_hourly AS (
  SELECT PULocationID AS pu, DOLocationID AS do_loc,
         (MONTH(tpep_pickup_datetime) * 10000
          + DAY(tpep_pickup_datetime) * 100
          + HOUR(tpep_pickup_datetime)) AS hr_key,
         AVG(total_amount) AS y_fare
  FROM yellow
  WHERE total_amount > 0 AND PULocationID IS NOT NULL
  GROUP BY 1, 2, 3
),
corridor_agg AS (
  SELECT COALESCE(z.Borough, 'Unknown') AS borough, z.Zone AS zone_name,
         MONTH(m.pickup_datetime) AS mo, COUNT(*) AS rides,
         COUNT(DISTINCT m.DOLocationID) AS uniq_dropoffs,
         ROUND(AVG(m.base_passenger_fare), 2) AS avg_fare,
         ROUND(AVG(c.y_fare), 2) AS ref_y_fare
  FROM fhvhv m
  LEFT JOIN yellow_hourly c
    ON m.PULocationID = c.pu AND m.DOLocationID = c.do_loc
   AND (MONTH(m.pickup_datetime) * 10000
        + DAY(m.pickup_datetime) * 100
        + HOUR(m.pickup_datetime)) = c.hr_key
  LEFT JOIN zones z ON m.PULocationID = z.LocationID
  WHERE m.base_passenger_fare > 0
  GROUP BY 1, 2, 3
)
SELECT borough, zone_name, mo, rides, uniq_dropoffs, avg_fare, ref_y_fare
FROM (
  SELECT *, DENSE_RANK() OVER (PARTITION BY borough ORDER BY rides DESC) AS rnk
  FROM corridor_agg
)
WHERE rnk <= 3
ORDER BY borough, rnk, mo
LIMIT 25;
"""

SQL_RANGE_41M = """
WITH nyc_wx AS (
  SELECT a.iata_code,
         CASE WHEN a.iata_code = 'JFK' THEN 132 ELSE 138 END AS zone_id,
         w.observation_hour_utc AS obs_ts,
         w.wind_speed_ms
  FROM weather w
  JOIN airports a ON w.isd_station_id = a.isd_station_id
  WHERE a.iata_code IN ('JFK', 'LGA')
    AND w.observation_hour_utc >= TO_TIMESTAMP_NTZ('2024-01-01 00:00:00')
    AND w.observation_hour_utc <  TO_TIMESTAMP_NTZ('2025-01-01 00:00:00')
)
SELECT wx.iata_code, HOUR(t.tpep_pickup_datetime) AS hr,
       COUNT(*) AS trips,
       ROUND(AVG(t.total_amount), 2) AS avg_fare,
       ROUND(AVG(wx.wind_speed_ms), 2) AS avg_wind
FROM yellow t
JOIN nyc_wx wx
  ON t.PULocationID = wx.zone_id
 AND t.tpep_pickup_datetime >= DATEADD(MINUTE, -30, wx.obs_ts)
 AND t.tpep_pickup_datetime <  DATEADD(MINUTE,  30, wx.obs_ts)
WHERE t.PULocationID IN (132, 138)
  AND t.total_amount > 0
GROUP BY 1, 2
ORDER BY 1, 2;
"""


def _connect():
    key_path = os.environ.get('SNOWFLAKE_PRIVATE_KEY_PATH', '')  # code-guard: keep
    pat_path = os.environ.get('SNOWFLAKE_PAT_PATH', '')  # code-guard: keep
    pat_val = os.environ.get('SNOWFLAKE_PAT', '')  # code-guard: keep
    if pat_path and not pat_val:
        with open(os.path.expanduser(pat_path), encoding='utf-8') as fh:
            pat_val = fh.read().strip()
    auth = {'password': os.environ.get('SNOWFLAKE_PASSWORD', '')}  # code-guard: keep
    if key_path:
        with open(key_path, encoding='utf-8') as fh:
            auth = {'private_key': base64.b64decode(''.join(s.strip() for s in fh if s.strip() and not s.strip().startswith('-----')))}
    elif pat_val:
        auth = {'authenticator': 'PROGRAMMATIC_ACCESS_TOKEN', 'token': pat_val}
    return importlib.import_module('snowflake.connector').connect(
        account=os.environ['SNOWFLAKE_ACCOUNT'], user=os.environ['SNOWFLAKE_USER'], role=os.environ.get('SNOWFLAKE_ROLE', 'ACCOUNTADMIN'), database=os.environ.get('SNOWFLAKE_DATABASE', 'FLASHPOINT_BENCH'), schema=os.environ.get('SNOWFLAKE_SCHEMA', 'PUBLIC'), **auth,  # code-guard: keep
    )


def _digest(rows: list[tuple]) -> str:
    canon = json.dumps([[str(v) for v in r] for r in rows], separators=(',', ':'))
    return hashlib.sha256(canon.encode()).hexdigest()[:SHA_HEX_LEN]


def _query_history(cur, sfqid: str) -> dict:
    cur.execute(QUERY_HIST_SQL, (sfqid,))
    row = cur.fetchone()
    if not row:
        return {}
    return {
        'elapsed_ms': row[0], 'exec_ms': row[1],
        'bytes_scanned_mb': round((row[2] or 0) / MIB_BYTES, 2),
        'spill_local_mb': round((row[3] or 0) / MIB_BYTES, 2),
        'spill_remote_mb': round((row[4] or 0) / MIB_BYTES, 2),
        'pct_local_cache': row[5],
    }


def _run_warm(warehouse: str, size: str, label: str, sql: str) -> dict:
    with closing(_connect()) as conn:
        cur = conn.cursor()
        cur.execute(WH_SET_SIZE_FMT.format(wh=warehouse, sz=size))
        cur.execute(f'USE WAREHOUSE {warehouse}')
        cur.execute('ALTER SESSION SET USE_CACHED_RESULT = FALSE')
        t0 = time.perf_counter()
        cur.execute(sql)
        rows = cur.fetchall()
        rec = {'label': label, 'size': size, 'wall_ms': round((time.perf_counter() - t0) * 1000.0, 1), 'rows': len(rows), 'sha': _digest(rows), 'sf_query_id': cur.sfqid, 'history': _query_history(cur, cur.sfqid)}
        print(f'{label:28s} | {size:7s} | wall={rec["wall_ms"]:8.1f}ms | rows={len(rows):2d} | sha={rec["sha"]} | hist={rec["history"]}', flush=True)
        return rec


def _run_cold(warehouse: str, size: str, label: str, sql: str) -> dict:
    with closing(_connect()) as conn, suppress(Exception):
        conn.cursor().execute(f'ALTER WAREHOUSE {warehouse} SUSPEND')
    return _run_warm(warehouse, size, label, sql)


def _run_burst(warehouse: str, size: str, threads: int = 8) -> dict:
    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=threads) as pool:
        runs = list(pool.map(
            lambda i: _run_warm(warehouse, size, f'burst_{i}', SQL_CORRIDOR_280M.replace('WHERE m.base_passenger_fare > 0', f'WHERE m.base_passenger_fare > 0 AND DAY(m.pickup_datetime) BETWEEN {(i % BURST_DAY_MOD) + 1} AND {(i % BURST_DAY_MOD) + 4}')),
            range(threads),
        ))
    return {'label': f'burst_{threads}x_{size}', 'wall_ms': round((time.perf_counter() - t0) * 1000.0, 1), 'runs': runs}


def _exec_ddl(cur, blk: str) -> None:
    for stmt in blk.strip().split(';'):
        if stmt.strip():
            cur.execute(stmt)


def _load_tables(warehouse: str, stage: str) -> None:
    blocks = [DDL_SETUP] + [tpl.format(stage=stage) for _, tpl in COPY_STATEMENTS]
    with closing(_connect()) as conn:
        cur = conn.cursor()
        cur.execute(f'USE WAREHOUSE {warehouse}')
        for blk in blocks:
            _exec_ddl(cur, blk)


def _collect_benchmarks(warehouse: str, sizes: list[str]) -> dict:
    runs, bursts = [], []
    for sz in sizes:
        runs.append(_run_cold(warehouse, sz, f'corridor_280m_cold_{sz}', SQL_CORRIDOR_280M))
        runs.append(_run_warm(warehouse, sz, f'corridor_280m_warm_{sz}', SQL_CORRIDOR_280M))
        runs.append(_run_cold(warehouse, sz, f'range_41m_cold_{sz}', SQL_RANGE_41M))
        bursts.append(_run_burst(warehouse, sz))
    return {'sizes': sizes, 'runs': runs, 'bursts': bursts}


def main() -> None:
    parser = argparse.ArgumentParser(description='Snowflake GCP us-central1 comparison harness')
    parser.add_argument('--warehouse', default='FLASHPOINT_TEST_WH')
    parser.add_argument('--stage', default='FP_GCS_STAGE', help='GCS parquet external stage')
    parser.add_argument('--load', action='store_true', help='Run native COPY INTO first')
    parser.add_argument('--sizes', default='XSMALL,SMALL', help='Comma-separated sizes')
    parser.add_argument('--out', default='snowflake_bench.json')
    args = parser.parse_args()
    require_cloud_spend('Snowflake cloud benchmark')
    if args.load:
        _load_tables(args.warehouse, args.stage)
    results = _collect_benchmarks(args.warehouse, args.sizes.split(','))
    with open(args.out, 'w') as fh:
        json.dump(results, fh, indent=2)
    print(f'Saved results to {args.out}', file=sys.stderr)


if __name__ == '__main__':
    main()
