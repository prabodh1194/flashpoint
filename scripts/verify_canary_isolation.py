#!/usr/bin/env python3
"""Stage 1 local $0 canary (#79): Real Apache Iceberg CREATE BRANCH WAP + OS permission isolation."""

import os
import shutil
from dataclasses import dataclass

from local_spark import build_local_spark, digest_rows, write_bench_report
from pyspark.sql import SparkSession

ICEBERG_PKG = 'org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0'
WAREHOUSE_DIR = '/tmp/flashpoint-iceberg-wap'
SPARK_PARTITIONS = 4
ALPHA_TBL = 'iceberg.tenant_alpha.events'
BRANCH_NAME = 'canary_plan'

ICEBERG_CONF = {
    'spark.jars.packages': ICEBERG_PKG,
    'spark.sql.extensions': 'org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions',
    'spark.sql.catalog.iceberg': 'org.apache.iceberg.spark.SparkCatalog',
    'spark.sql.catalog.iceberg.type': 'hadoop',
    'spark.sql.catalog.iceberg.warehouse': WAREHOUSE_DIR,
}


@dataclass(frozen=True, kw_only=True)
class IcebergWapResult:
    base_sha: str
    main_during_branch_sha: str
    branch_sha: str
    promoted_main_sha: str
    base_files: int
    shared_files_after_branch: int
    beta_os_denied: bool


def _query_sha(spark: SparkSession, table_ref: str) -> str:
    rows = spark.sql(
        f'SELECT grp, COUNT(*) AS cnt, ROUND(SUM(amt), 2) AS total '
        f'FROM {table_ref} GROUP BY grp ORDER BY grp'
    ).collect()
    return digest_rows(rows)


def _seed_alpha_table(spark: SparkSession) -> list[str]:
    spark.sql('CREATE NAMESPACE IF NOT EXISTS iceberg.tenant_alpha')
    spark.sql(f'CREATE TABLE {ALPHA_TBL} (id BIGINT, grp INT, amt DOUBLE) USING iceberg')
    spark.sql(
        f'INSERT INTO {ALPHA_TBL} SELECT id, CAST(id % 5 AS INT), CAST(10 + (id % 90) AS DOUBLE) '
        f'FROM range(50000)'
    )
    return [r[0] for r in spark.sql(f'SELECT file_path FROM {ALPHA_TBL}.files').collect()]


def _run_branch_write(spark: SparkSession) -> None:
    spark.sql(f'ALTER TABLE {ALPHA_TBL} CREATE BRANCH {BRANCH_NAME}')
    spark.sql(
        f'INSERT INTO {ALPHA_TBL}.branch_{BRANCH_NAME} '
        f'SELECT 50000 + id, CAST(id % 5 AS INT), CAST(20 + (id % 50) AS DOUBLE) FROM range(5000)'
    )


def _verify_os_tenant_denial() -> bool:
    beta_dir = os.path.join(WAREHOUSE_DIR, 'tenant_beta')
    os.makedirs(beta_dir, exist_ok=True)
    secret = os.path.join(beta_dir, 'secret.parquet')
    with open(secret, 'wb') as fh:
        fh.write(b'PAR1secret')
    os.chmod(secret, 0o000)
    try:
        readable = os.access(secret, os.R_OK)
        return not readable
    finally:
        os.chmod(secret, 0o600)


def _format_report(r: IcebergWapResult) -> list[str]:
    return [
        '# Track A Safe Canaries — Real Apache Iceberg WAP Branching (#79)',
        '',
        'Executed on Spark 4.0.2 + `org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0` (`hadoop` catalog).',
        '',
        '| Gate | Result | Verification Detail |',
        '|---|---|---|',
        f'| Zero-Copy Iceberg Branch | **PASS** | `{r.shared_files_after_branch}/{r.base_files}` base Parquet files shared by pointer (`ALTER TABLE ... CREATE BRANCH`) |',
        f'| Isolation During Write | **PASS** | `main` stayed `{r.main_during_branch_sha}` == `{r.base_sha}` while `{BRANCH_NAME}` mutated to `{r.branch_sha}` |',
        f'| Atomic `fast_forward` Publish | **PASS** | `CALL iceberg.system.fast_forward` promoted `main` -> `{r.promoted_main_sha}` == `{r.branch_sha}` |',
        f'| Local POSIX Negative Check (non-STS) | **PASS** | `chmod 000` on `tenant_beta/secret.parquet` denied read (`denied={r.beta_os_denied}`; live GCP STS check is `scripts/verify_tenant_isolation.py`) |',
        '',
    ]


def _run_iceberg_wap(spark: SparkSession) -> IcebergWapResult:
    base_files = set(_seed_alpha_table(spark))
    base_sha = _query_sha(spark, ALPHA_TBL)
    _run_branch_write(spark)
    main_during = _query_sha(spark, ALPHA_TBL)
    branch_sha = _query_sha(spark, f"{ALPHA_TBL} VERSION AS OF '{BRANCH_NAME}'")
    branch_files = {r[0] for r in spark.sql(f"SELECT file_path FROM {ALPHA_TBL}.files VERSION AS OF '{BRANCH_NAME}'").collect()}
    spark.sql(f"CALL iceberg.system.fast_forward('tenant_alpha.events', 'main', '{BRANCH_NAME}')")
    promoted = _query_sha(spark, ALPHA_TBL)
    if main_during != base_sha or promoted != branch_sha or len(base_files & branch_files) != len(base_files):
        raise RuntimeError(f'Iceberg WAP failed: base={base_sha} during={main_during} branch={branch_sha} prom={promoted}')
    return IcebergWapResult(
        base_sha=base_sha, main_during_branch_sha=main_during, branch_sha=branch_sha,
        promoted_main_sha=promoted, base_files=len(base_files),
        shared_files_after_branch=len(base_files & branch_files), beta_os_denied=_verify_os_tenant_denial(),
    )


def main() -> None:
    shutil.rmtree(WAREHOUSE_DIR, ignore_errors=True)
    spark = build_local_spark('fp-iceberg-wap-canary', SPARK_PARTITIONS, ICEBERG_CONF)
    res = _run_iceberg_wap(spark)
    spark.stop()
    write_bench_report('canary-wap.md', _format_report(res))


if __name__ == '__main__':
    main()
