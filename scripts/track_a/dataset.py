"""Real Hugging Face NYC Taxi Parquet loader and partition builder."""

import os
import urllib.request
from typing import Any

from track_a.config import (
    FEB_CORR_PATH,
    FHVHV_MAR_PART,
    FHVHV_MAR_RAW,
    FHVHV_MAR_URL,
    HF_DIR,
    YELLOW_FEB_RAW,
    YELLOW_FEB_URL,
    YELLOW_MAR_RAW,
    YELLOW_MAR_URL,
)
from track_a.models import DatasetPaths, DatasetProfile

MIN10_DIVISOR = 10
PCT_SCALE = 100.0
PRE_LOCKDOWN_END_DAY = 10
POST_LOCKDOWN_START_DAY = 18
TOP_ZONE_COUNT = 10


def _download_if_missing(url: str, dest: str) -> None:
    if os.path.exists(dest):
        return
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    urllib.request.urlretrieve(url, dest)  # noqa: S310


def _build_feb_corridors(spark: Any) -> None:
    if os.path.exists(FEB_CORR_PATH):
        return
    spark.read.parquet(YELLOW_FEB_RAW).createOrReplaceTempView('feb_yellow')
    spark.sql(
        'SELECT CAST(PULocationID AS INT) AS pu, CAST(DOLocationID AS INT) AS do_loc, '
        'HOUR(tpep_pickup_datetime) AS hr, '
        f'CAST(FLOOR(MINUTE(tpep_pickup_datetime) / {MIN10_DIVISOR}) AS INT) AS min10, '
        'COUNT(*) AS feb_trips, AVG(total_amount) AS feb_avg_fare '
        'FROM feb_yellow GROUP BY 1, 2, 3, 4'
    ).write.mode('overwrite').parquet(FEB_CORR_PATH)


def _build_fhvhv_partitioned(spark: Any) -> None:
    if os.path.exists(FHVHV_MAR_PART):
        return
    spark.read.parquet(FHVHV_MAR_RAW).selectExpr(
        '*',
        'DAY(pickup_datetime) AS day',
        'HOUR(pickup_datetime) AS hr',
        f'CAST(FLOOR(MINUTE(pickup_datetime) / {MIN10_DIVISOR}) AS INT) AS min10',
    ).write.mode('overwrite').partitionBy('day').parquet(FHVHV_MAR_PART)


def ensure_hf_dataset(spark: Any) -> DatasetPaths:
    """Download real Hugging Face NYC Taxi Parquets if needed and prepare views."""
    os.makedirs(HF_DIR, exist_ok=True)
    _download_if_missing(FHVHV_MAR_URL, FHVHV_MAR_RAW)
    _download_if_missing(YELLOW_FEB_URL, YELLOW_FEB_RAW)
    _download_if_missing(YELLOW_MAR_URL, YELLOW_MAR_RAW)
    _build_feb_corridors(spark)
    _build_fhvhv_partitioned(spark)
    return DatasetPaths(
        fhvhv_part_path=FHVHV_MAR_PART,
        feb_ref_path=FEB_CORR_PATH,
        yellow_mar_path=YELLOW_MAR_RAW,
    )


def _query_top_zones(spark: Any, where_clause: str) -> list[int]:
    rows = spark.sql(
        f'SELECT PULocationID, COUNT(*) AS c FROM mar_fhvhv WHERE {where_clause} '
        f'GROUP BY PULocationID ORDER BY c DESC LIMIT {TOP_ZONE_COUNT}'
    ).collect()
    return [int(r['PULocationID']) for r in rows]


def _query_yellow_null_pct(spark: Any, where_clause: str) -> float:
    row = spark.sql(
        'SELECT COUNT(*) AS n, SUM(CASE WHEN RatecodeID IS NULL THEN 1 ELSE 0 END) AS nulls '
        f'FROM yellow_mar WHERE {where_clause}'
    ).collect()[0]
    pct = round(PCT_SCALE * int(row['nulls']) / max(int(row['n']), 1), 2)
    return pct


def _count_rows(spark: Any, view: str) -> int:
    return int(spark.sql(f'SELECT COUNT(*) FROM {view}').collect()[0][0])


def _query_window(spark: Any, expr: str, where_clause: str) -> Any:
    return spark.sql(f'SELECT {expr} FROM mar_fhvhv WHERE {where_clause}').collect()[0]


def collect_dataset_profile(spark: Any) -> DatasetProfile:
    """Compute real NYC Taxi March/Feb 2020 distribution and shift stats."""
    pre = _query_window(spark, 'COUNT(*) AS n, SUM(CASE WHEN originating_base_num IS NULL THEN 1 ELSE 0 END) AS bnull', f'day <= {PRE_LOCKDOWN_END_DAY}')
    post = _query_window(spark, 'COUNT(*) AS n, COUNT(DISTINCT day) AS d', f'day >= {POST_LOCKDOWN_START_DAY}')
    return DatasetProfile(
        fhvhv_mar_rows=_count_rows(spark, 'mar_fhvhv'),
        yellow_feb_rows=_count_rows(spark, 'feb_yellow'),
        yellow_mar_rows=_count_rows(spark, 'yellow_mar'),
        feb_corridor_rows=_count_rows(spark, 'feb_ref'),
        pre_avg_daily_trips=round(int(pre['n']) / float(PRE_LOCKDOWN_END_DAY), 1),
        post_avg_daily_trips=round(int(post['n']) / max(float(post['d']), 1.0), 1),
        pre_base_null_pct=round(PCT_SCALE * int(pre['bnull']) / max(int(pre['n']), 1), 2),
        yellow_pre_ratecode_null_pct=_query_yellow_null_pct(spark, 'DAY(tpep_pickup_datetime) <= 10'),
        yellow_post_ratecode_null_pct=_query_yellow_null_pct(spark, 'DAY(tpep_pickup_datetime) >= 18'),
        pre_top_zones=_query_top_zones(spark, f'day <= {PRE_LOCKDOWN_END_DAY}'),
        post_top_zones=_query_top_zones(spark, f'day >= {POST_LOCKDOWN_START_DAY}'),
    )
