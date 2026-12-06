#!/usr/bin/env python3
"""Verify Iceberg CRUD, snapshot time-travel (#13), and cross-session visibility (#14)."""

import argparse
import os
import shutil

from pyspark.sql import SparkSession

ICEBERG_VERSION = '1.10.0'
ICEBERG_PKG = f'org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:{ICEBERG_VERSION}'
DEFAULT_WAREHOUSE = '/tmp/flashpoint-iceberg-verify'
EXPECTED_SNAP1_ROWS = 1
EXPECTED_SNAP2_ROWS = 2


def _build_session(app_name: str, warehouse: str, remote_url: str) -> SparkSession:
    if remote_url:
        return SparkSession.builder.appName(app_name).remote(remote_url).getOrCreate()
    return (
        SparkSession.builder.appName(app_name)
        .master('local[2]')
        .config('spark.jars.packages', ICEBERG_PKG)
        .config(
            'spark.sql.extensions',
            'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions',
        )
        .config('spark.sql.catalog.iceberg', 'org.apache.iceberg.spark.SparkCatalog')
        .config('spark.sql.catalog.iceberg.type', 'hadoop')
        .config('spark.sql.catalog.iceberg.warehouse', warehouse)
        .getOrCreate()
    )


def _write_two_snapshots(spark: SparkSession) -> int:
    spark.sql('CREATE NAMESPACE IF NOT EXISTS iceberg.fp_test')
    spark.sql('DROP TABLE IF EXISTS iceberg.fp_test.events')
    spark.sql('CREATE TABLE iceberg.fp_test.events (id BIGINT, tag STRING) USING iceberg')
    spark.sql("INSERT INTO iceberg.fp_test.events VALUES (1, 'cold')")
    spark.sql("INSERT INTO iceberg.fp_test.events VALUES (2, 'warm')")
    snaps = spark.sql(
        'SELECT snapshot_id FROM iceberg.fp_test.events.snapshots ORDER BY committed_at ASC'
    ).collect()
    return int(snaps[0][0])


def _assert_time_travel(spark: SparkSession, snap1_id: int) -> None:
    snap1_cnt = spark.sql(
        f'SELECT count(*) FROM iceberg.fp_test.events VERSION AS OF {snap1_id}'
    ).collect()[0][0]
    latest_cnt = spark.sql('SELECT count(*) FROM iceberg.fp_test.events').collect()[0][0]
    if int(snap1_cnt) != EXPECTED_SNAP1_ROWS or int(latest_cnt) != EXPECTED_SNAP2_ROWS:
        raise RuntimeError(f'unexpected row counts: snap1={snap1_cnt}, latest={latest_cnt}')


def _verify_cross_session(warehouse: str, remote_url: str) -> int:
    spark2 = _build_session('iceberg-verify-session2', warehouse, remote_url)
    cnt = int(spark2.sql('SELECT count(*) FROM iceberg.fp_test.events').collect()[0][0])
    spark2.stop()
    if cnt != EXPECTED_SNAP2_ROWS:
        raise RuntimeError(f'cross-session catalog count mismatch: {cnt}')
    return cnt


def main() -> None:
    parser = argparse.ArgumentParser(description='Verify Iceberg time-travel and catalog persistence.')
    parser.add_argument('--warehouse', default=DEFAULT_WAREHOUSE)
    parser.add_argument('--remote', default='')
    args = parser.parse_args()
    if not args.remote and os.path.isdir(args.warehouse):
        shutil.rmtree(args.warehouse)
    s1 = _build_session('iceberg-verify-session1', args.warehouse, args.remote)
    snap1_id = _write_two_snapshots(s1)
    _assert_time_travel(s1, snap1_id)
    s1.stop()
    cross_cnt = _verify_cross_session(args.warehouse, args.remote)
    print(f'ok: Iceberg time-travel (snap1={snap1_id}) + cross-session read ({cross_cnt} rows) passed')


if __name__ == '__main__':
    main()
