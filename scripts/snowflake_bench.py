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

GCS_BASE_DEFAULT = 'gs://flashpoint-dev-query-results-gen-lang-client-0006564151'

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


def _load_private_key_der(path: str) -> bytes:
    with open(path, encoding='utf-8') as fh:
        lines = [line.strip() for line in fh if line.strip() and not line.strip().startswith('-----')]
    return base64.b64decode(''.join(lines))


def _connect():
    try:
        snowflake_connector = importlib.import_module('snowflake.connector')
    except ImportError as exc:
        raise SystemExit(
            'Missing snowflake-connector-python. '
            'Install with: uv pip install snowflake-connector-python'
        ) from exc

    account = os.environ.get('SNOWFLAKE_ACCOUNT')
    user = os.environ.get('SNOWFLAKE_USER')
    key_path = os.environ.get('SNOWFLAKE_PRIVATE_KEY_PATH')
    password = os.environ.get('SNOWFLAKE_PASSWORD')
    if not account or not user or (not key_path and not password):
        raise SystemExit(
            'Set SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, and either SNOWFLAKE_PRIVATE_KEY_PATH or SNOWFLAKE_PASSWORD'
        )

    kwargs: dict = {
        'account': account,
        'user': user,
        'role': os.environ.get('SNOWFLAKE_ROLE', 'ACCOUNTADMIN'),
        'database': os.environ.get('SNOWFLAKE_DATABASE', 'FLASHPOINT_BENCH'),
        'schema': os.environ.get('SNOWFLAKE_SCHEMA', 'PUBLIC'),
    }
    if key_path:
        kwargs['private_key'] = _load_private_key_der(key_path)
    else:
        kwargs['password'] = password
    return snowflake_connector.connect(**kwargs)


def _digest(rows: list[tuple]) -> str:
    canon = json.dumps([[str(v) for v in r] for r in rows], separators=(',', ':'))
    return hashlib.sha256(canon.encode()).hexdigest()[:12]


def _query_history(cur, sfqid: str) -> dict:
    cur.execute(
        """
        SELECT TOTAL_ELAPSED_TIME, EXECUTION_TIME, BYTES_SCANNED,
               BYTES_SPILLED_TO_LOCAL_STORAGE, BYTES_SPILLED_TO_REMOTE_STORAGE,
               PERCENTAGE_SCANNED_FROM_CACHE
        FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY())
        WHERE QUERY_ID = %s
        LIMIT 1
        """,
        (sfqid,),
    )
    row = cur.fetchone()
    if not row:
        return {}
    return {
        'elapsed_ms': row[0],
        'exec_ms': row[1],
        'bytes_scanned_mb': round((row[2] or 0) / 1048576.0, 2),
        'spill_local_mb': round((row[3] or 0) / 1048576.0, 2),
        'spill_remote_mb': round((row[4] or 0) / 1048576.0, 2),
        'pct_local_cache': row[5],
    }


def _run_one(warehouse: str, size: str, label: str, sql: str, suspend_first: bool) -> dict:
    conn = _connect()
    try:
        cur = conn.cursor()
        if suspend_first:
            try:
                cur.execute(f'ALTER WAREHOUSE {warehouse} SUSPEND')
            except Exception:  # code-guard: keep
                pass
        cur.execute(f"ALTER WAREHOUSE {warehouse} SET WAREHOUSE_SIZE = '{size}'")
        cur.execute(f'USE WAREHOUSE {warehouse}')
        cur.execute('ALTER SESSION SET USE_CACHED_RESULT = FALSE')

        t0 = time.perf_counter()
        cur.execute(sql)
        rows = cur.fetchall()
        wall_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        hist = _query_history(cur, cur.sfqid)
        rec = {
            'label': label,
            'size': size,
            'wall_ms': wall_ms,
            'rows': len(rows),
            'sha': _digest(rows),
            'sf_query_id': cur.sfqid,
            'history': hist,
        }
        print(
            f'{label:28s} | {size:7s} | wall={wall_ms:8.1f}ms | rows={len(rows):2d} '
            f'| sha={rec["sha"]} | hist={hist}',
            flush=True,
        )
        return rec
    finally:
        conn.close()


def _run_burst(warehouse: str, size: str, threads: int = 8) -> dict:
    def one(idx: int) -> dict:
        d_start = (idx % 12) + 1
        flt = (
            f'WHERE m.base_passenger_fare > 0 '
            f'AND DAY(m.pickup_datetime) BETWEEN {d_start} AND {d_start + 3}'
        )
        sql = SQL_CORRIDOR_280M.replace('WHERE m.base_passenger_fare > 0', flt)
        return _run_one(warehouse, size, f'burst_{idx}', sql, suspend_first=False)

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=threads) as pool:
        runs = list(pool.map(one, range(threads)))
    wall_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    return {'label': f'burst_{threads}x_{size}', 'wall_ms': wall_ms, 'runs': runs}


def _load_tables(warehouse: str, stage: str) -> None:
    conn = _connect()
    try:
        cur = conn.cursor()
        cur.execute(f'USE WAREHOUSE {warehouse}')
        for stmt in DDL_SETUP.strip().split(';'):
            if stmt.strip():
                cur.execute(stmt)
        for name, ddl_tpl in COPY_STATEMENTS:
            t0 = time.perf_counter()
            for stmt in ddl_tpl.format(stage=stage).strip().split(';'):
                if stmt.strip():
                    cur.execute(stmt)
            print(f'Loaded {name} in {time.perf_counter() - t0:.1f}s', flush=True)
    finally:
        conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description='Snowflake GCP us-central1 comparison harness')
    parser.add_argument('--warehouse', default='FLASHPOINT_TEST_WH')
    parser.add_argument('--stage', default='FP_GCS_STAGE', help='GCS parquet external stage')
    parser.add_argument('--load', action='store_true', help='Run native COPY INTO first')
    parser.add_argument('--sizes', default='XSMALL,SMALL', help='Comma-separated sizes')
    parser.add_argument('--out', default='snowflake_bench.json')
    args = parser.parse_args()

    if args.load:
        _load_tables(args.warehouse, args.stage)

    results: dict = {'sizes': args.sizes.split(','), 'runs': [], 'bursts': []}
    for size in results['sizes']:
        results['runs'].append(
            _run_one(
                args.warehouse,
                size,
                f'corridor_280m_cold_{size}',
                SQL_CORRIDOR_280M,
                suspend_first=True,
            )
        )
        results['runs'].append(
            _run_one(
                args.warehouse,
                size,
                f'corridor_280m_warm_{size}',
                SQL_CORRIDOR_280M,
                suspend_first=False,
            )
        )
        results['runs'].append(
            _run_one(
                args.warehouse,
                size,
                f'range_41m_cold_{size}',
                SQL_RANGE_41M,
                suspend_first=True,
            )
        )
        results['bursts'].append(_run_burst(args.warehouse, size))

    with open(args.out, 'w') as fh:
        json.dump(results, fh, indent=2)
    print(f'Saved results to {args.out}', file=sys.stderr)


if __name__ == '__main__':
    main()
