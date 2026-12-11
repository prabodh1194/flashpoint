"""End-to-end Spark 4.0.2 proofs for Sidecar Pruning & L3 Direct-Array Agg Pushdown."""

from __future__ import annotations

import sys
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent))
from range_prefix_bench import MIN_DENOM_MS, ModeCfg, RunStats, build_spark, run_timed

ETH_V2 = Path("/tmp/flashpoint-native-bench/eth_tx_sorted_v2.parquet")
LIQ_DIR = Path("/tmp/flashpoint-native-bench/liquid_direct_agg")
ADV_PQ = Path("/tmp/flashpoint-native-bench/adv_null_grp.parquet")
RARE_MISSING = "0xdeadbeef00000000000000000000000000000001"
DEFAULT_CFG = ModeCfg(eager="true", prefix="true")


@dataclass(frozen=True, kw_only=True)
class DirectCase:
    tag: str
    query: str
    ref_view: str
    liq_view: str


def setup_views(spark: SparkSession) -> str:
    LIQ_DIR.mkdir(parents=True, exist_ok=True)
    spark.read.parquet(str(ETH_V2)).createOrReplaceTempView("v2_pq")
    spark.read.format("flashpoint-liquid").load(str(ETH_V2)).createOrReplaceTempView("v2_sc")
    spark.read.format("flashpoint-liquid").option("liquidCacheDir", str(LIQ_DIR)).load(str(ETH_V2)).createOrReplaceTempView("v2_liq")
    spark.sql(
        "SELECT block_number, CASE WHEN block_number % 5 = 0 THEN NULL ELSE receipt_status END AS receipt_status, "
        "CASE WHEN block_number % 3 = 0 THEN NULL ELSE gas END AS gas FROM v2_pq LIMIT 25000"
    ).coalesce(1).write.mode("overwrite").parquet(str(ADV_PQ))
    adv_file = next(ADV_PQ.glob("*.parquet"))
    spark.read.parquet(str(adv_file)).createOrReplaceTempView("adv_pq")
    spark.read.format("flashpoint-liquid").option("liquidCacheDir", str(LIQ_DIR)).load(str(adv_file)).createOrReplaceTempView("adv_liq")
    return str(spark.sql("SELECT to_address FROM v2_pq WHERE to_address IS NOT NULL GROUP BY to_address HAVING COUNT(*) = 1 LIMIT 1").first()[0])


def _timed_with_flag(spark: SparkSession, sql: str, pushdown_flag: str) -> RunStats:
    spark.conf.set("spark.flashpoint.directAggPushdown", pushdown_flag)
    return run_timed(spark, sql, DEFAULT_CFG)


def _verify_one_sidecar(spark: SparkSession, label: str, tmpl: str) -> None:
    ref_res = _timed_with_flag(spark, tmpl.format(t="v2_pq"), "true")
    sc_res = _timed_with_flag(spark, tmpl.format(t="v2_sc"), "true")
    assert ref_res.sha == sc_res.sha and ref_res.rows == sc_res.rows, f"{label} SHA mismatch"
    gain = ref_res.warm_ms / max(sc_res.warm_ms, MIN_DENOM_MS)
    print(f"{label} rows={sc_res.rows} stock_ms={ref_res.warm_ms:.1f} fp_ms={sc_res.warm_ms:.1f} speedup={gain:.2f}x sha={sc_res.sha}")


def verify_sidecar_pruning(spark: SparkSession, rare_addr: str) -> None:
    _verify_one_sidecar(spark, "SIDECAR_NEG_BLOOM", f"SELECT COUNT(*), SUM(gas) FROM {{t}} WHERE to_address = '{RARE_MISSING}'")
    _verify_one_sidecar(spark, "SIDECAR_POS_BLOOM", f"SELECT block_number, gas FROM {{t}} WHERE to_address = '{rare_addr}'")
    _verify_one_sidecar(spark, "SIDECAR_RANGE_2_6PCT", "SELECT to_address, COUNT(*), SUM(gas) FROM {t} WHERE block_number BETWEEN 5541500 AND 5541650 GROUP BY to_address")


def _verify_one_direct(spark: SparkSession, item: DirectCase) -> None:
    stock = _timed_with_flag(spark, item.query.format(t=item.ref_view), "true")
    hashagg = _timed_with_flag(spark, item.query.format(t=item.liq_view), "false")
    direct = _timed_with_flag(spark, item.query.format(t=item.liq_view), "true")
    assert stock.sha == direct.sha == hashagg.sha, f"{item.tag} SHA mismatch"
    assert "HashAggregate" not in direct.plan and "DirectAgg(" in direct.plan, direct.plan
    print(f"{item.tag} groups={direct.rows} stock_ms={stock.warm_ms:.1f} hashagg_ms={hashagg.warm_ms:.1f} direct_ms={direct.warm_ms:.1f} vs_stock={stock.warm_ms / max(direct.warm_ms, MIN_DENOM_MS):.2f}x vs_hashagg={hashagg.warm_ms / max(direct.warm_ms, MIN_DENOM_MS):.2f}x sha={direct.sha}")


def verify_direct_pushdown(spark: SparkSession) -> None:
    _verify_one_direct(spark, DirectCase(tag="DIRECT_AGG_FULL", ref_view="v2_pq", liq_view="v2_liq", query="SELECT block_number, receipt_status, COUNT(*), COUNT(gas), SUM(gas), MIN(gas), MAX(gas) FROM {t} GROUP BY block_number, receipt_status"))
    _verify_one_direct(spark, DirectCase(tag="DIRECT_AGG_FILTERED", ref_view="v2_pq", liq_view="v2_liq", query="SELECT block_number, receipt_status, COUNT(*), SUM(gas), MIN(gas), MAX(gas) FROM {t} WHERE block_number BETWEEN 5541500 AND 5543500 GROUP BY block_number, receipt_status"))
    _verify_one_direct(spark, DirectCase(tag="ADV_NULL_DIRECT_AGG", ref_view="adv_pq", liq_view="adv_liq", query="SELECT block_number, receipt_status, COUNT(*), COUNT(gas), SUM(gas), MIN(gas), MAX(gas) FROM {t} GROUP BY block_number, receipt_status"))


def run_all_checks(spark: SparkSession) -> None:
    rare_addr = setup_views(spark)
    verify_sidecar_pruning(spark, rare_addr)
    verify_direct_pushdown(spark)


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        run_all_checks(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
