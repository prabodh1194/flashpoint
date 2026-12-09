#!/usr/bin/env python3
"""Verify Iceberg CRUD, snapshot time-travel (#13), and multi-session catalogs (#14/#15)."""

import argparse
import os
import shutil
from dataclasses import dataclass

from cloud_guard import require_cloud_spend
from pyspark.sql import SparkSession

ICEBERG_VERSION = '1.10.0'
RUNTIME_PKG = f'org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:{ICEBERG_VERSION}'
GCP_BUNDLE_PKG = f'org.apache.iceberg:iceberg-gcp-bundle:{ICEBERG_VERSION}'
BIGLAKE_REST_URI = 'https://biglake.googleapis.com/iceberg/v1/restcatalog'
DEFAULT_WAREHOUSE = '/tmp/flashpoint-iceberg-verify'
EXPECTED_SNAP1_ROWS = 1
EXPECTED_SNAP2_ROWS = 2


@dataclass(frozen=True, kw_only=True)
class VerifyConfig:
    warehouse: str
    remote_url: str
    catalog_type: str
    uri: str
    project_id: str
    vended: bool


def _packages_for(warehouse: str, catalog_type: str) -> str:
    if warehouse.startswith(('gs://', 'bl://')) or catalog_type == 'rest':
        return f'{RUNTIME_PKG},{GCP_BUNDLE_PKG}'
    return RUNTIME_PKG


def _configure_rest(builder: SparkSession.Builder, cfg: VerifyConfig) -> SparkSession.Builder:
    builder = (
        builder.config('spark.sql.catalog.iceberg.uri', cfg.uri or BIGLAKE_REST_URI)
        .config(
            'spark.sql.catalog.iceberg.rest.auth.type',
            'org.apache.iceberg.gcp.auth.GoogleAuthManager',
        )
        .config('spark.sql.catalog.iceberg.header.x-goog-user-project', cfg.project_id)
    )
    if cfg.vended:
        return builder.config(
            'spark.sql.catalog.iceberg.header.X-Iceberg-Access-Delegation',
            'vended-credentials',
        )
    return builder


def _configure_catalog(builder: SparkSession.Builder, cfg: VerifyConfig) -> SparkSession.Builder:
    builder = (
        builder.config('spark.sql.catalog.iceberg', 'org.apache.iceberg.spark.SparkCatalog')
        .config('spark.sql.catalog.iceberg.type', cfg.catalog_type)
        .config('spark.sql.catalog.iceberg.warehouse', cfg.warehouse)
    )
    if cfg.warehouse.startswith(('gs://', 'bl://')) or cfg.catalog_type == 'rest':
        builder = builder.config(
            'spark.sql.catalog.iceberg.io-impl', 'org.apache.iceberg.gcp.gcs.GCSFileIO'
        )
    return _configure_rest(builder, cfg) if cfg.catalog_type == 'rest' else builder


def _build_session(app_name: str, cfg: VerifyConfig) -> SparkSession:
    if cfg.remote_url:
        return SparkSession.builder.appName(app_name).remote(cfg.remote_url).getOrCreate()
    base = (
        SparkSession.builder.appName(app_name)
        .master('local[2]')
        .config('spark.jars.packages', _packages_for(cfg.warehouse, cfg.catalog_type))
        .config(
            'spark.sql.extensions',
            'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions',
        )
    )
    return _configure_catalog(base, cfg).getOrCreate()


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


def _verify_cross_session(cfg: VerifyConfig) -> int:
    spark2 = _build_session('iceberg-verify-session2', cfg)
    cnt = int(spark2.sql('SELECT count(*) FROM iceberg.fp_test.events').collect()[0][0])
    if cnt != EXPECTED_SNAP2_ROWS:
        spark2.stop()
        raise RuntimeError(f'cross-session catalog count mismatch: {cnt}')
    spark2.sql('DROP TABLE IF EXISTS iceberg.fp_test.events PURGE')
    spark2.stop()
    return cnt


def _parse_config() -> VerifyConfig:
    parser = argparse.ArgumentParser(description='Verify Iceberg time-travel and catalog persistence.')
    parser.add_argument('--warehouse', default=DEFAULT_WAREHOUSE)
    parser.add_argument('--remote', default='')
    parser.add_argument('--catalog-type', choices=('hadoop', 'rest'), default='hadoop')
    parser.add_argument('--uri', default='')
    parser.add_argument('--project-id', default='')
    parser.add_argument('--vended-credentials', action='store_true')
    args = parser.parse_args()
    return VerifyConfig(
        warehouse=args.warehouse,
        remote_url=args.remote,
        catalog_type=args.catalog_type,
        uri=args.uri,
        project_id=args.project_id,
        vended=args.vended_credentials,
    )


def main() -> None:
    cfg = _parse_config()
    if cfg.warehouse.startswith(('gs://', 'bl://')) or cfg.catalog_type == 'rest':
        require_cloud_spend('GCS/BigLake Iceberg verify')
    if not cfg.remote_url and os.path.isdir(cfg.warehouse):
        shutil.rmtree(cfg.warehouse)
    s1 = _build_session('iceberg-verify-session1', cfg)
    snap1_id = _write_two_snapshots(s1)
    _assert_time_travel(s1, snap1_id)
    s1.stop()
    cross_cnt = _verify_cross_session(cfg)
    print(f'ok: Iceberg time-travel (snap1={snap1_id}) + cross-session ({cross_cnt} rows) passed')


if __name__ == '__main__':
    main()
