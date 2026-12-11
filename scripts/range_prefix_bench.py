"""End-to-end Spark 4.0.2 benchmark + adversarial proof for RangePrefixAggExec."""

from __future__ import annotations

import hashlib
import os
import time
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
JAR = ROOT / "driver/ext/target/flashpoint-plan-ext-0.1.0.jar"
LIB_DIR = ROOT / "driver/native-engine/build/release"
LIB_FILE = LIB_DIR / "libflashpoint_native.dylib"
ETH_PQ = Path("/tmp/flashpoint-hf/eth_tx_spark.parquet")
LIQ_DIR = Path("/tmp/flashpoint-native-bench/liquid_range_prefix")
WIN_1K_COUNT = 1_440
WIN_14K_COUNT = 14_300
HALF_5M_SEC = 300
HALF_30M_SEC = 1_800
MS_PER_SEC = 1000.0
MIN_DENOM_MS = 0.001
MEM_GB = "4g"


@dataclass(frozen=True, kw_only=True)
class ModeCfg:
    eager: str
    prefix: str


@dataclass(frozen=True, kw_only=True)
class RunStats:
    cold_ms: float
    warm_ms: float
    sha: str
    rows: int
    plan: str


@dataclass(frozen=True, kw_only=True)
class BenchSpec:
    label: str
    win_view: str
    half_sec: int
    include_rb_only: str


def build_spark() -> SparkSession:
    os.environ["FLASHPOINT_NATIVE_LIB"] = str(LIB_FILE)
    opts = f"-Djava.library.path={LIB_DIR} -Dflashpoint.native.lib={LIB_FILE}"
    return (
        SparkSession.builder.appName("fp-range-prefix-bench")
        .master("local[4]")
        .config("spark.driver.memory", MEM_GB)
        .config("spark.jars", str(JAR))
        .config("spark.sql.extensions", "io.flashpoint.FlashpointPlanExtensions")
        .config("spark.driver.extraJavaOptions", opts)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.flashpoint.rangeEquiJoin", "true")
        .getOrCreate()
    )


def _fmt_val(v: object) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, float):
        return f"{v:.6f}"
    return str(v)


def hash_rows(rows: list) -> str:
    lines = sorted("|".join(_fmt_val(v) for v in r) for r in rows)
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()[:12]


def run_timed(spark: SparkSession, sql: str, cfg: ModeCfg) -> RunStats:
    spark.conf.set("spark.flashpoint.eagerRangeAgg", cfg.eager)
    spark.conf.set("spark.flashpoint.rangePrefixAgg", cfg.prefix)
    plan_txt = str(spark.sql(f"EXPLAIN {sql}").collect()[0][0])
    t0 = time.perf_counter()
    rows = spark.sql(sql).collect()
    cold_ms = (time.perf_counter() - t0) * MS_PER_SEC
    t1 = time.perf_counter()
    rows2 = spark.sql(sql).collect()
    warm_ms = (time.perf_counter() - t1) * MS_PER_SEC
    sha1, sha2 = hash_rows(rows), hash_rows(rows2)
    if sha1 != sha2:
        raise RuntimeError(f"Non-deterministic SHA {sha1} vs {sha2}")
    return RunStats(cold_ms=cold_ms, warm_ms=warm_ms, sha=sha1, rows=len(rows), plan=plan_txt)


def register_tables(spark: SparkSession) -> None:
    LIQ_DIR.mkdir(parents=True, exist_ok=True)
    spark.read.parquet(str(ETH_PQ)).createOrReplaceTempView("eth_pq")
    spark.read.format("flashpoint-liquid").option("liquid_dir", str(LIQ_DIR)).load(str(ETH_PQ)).createOrReplaceTempView("eth_liq")
    bounds = spark.sql("SELECT MIN(unix_timestamp(block_ts)), MAX(unix_timestamp(block_ts)) FROM eth_pq").first()
    lo_s, span = int(bounds[0]), max(1, int(bounds[1]) - int(bounds[0]))
    for vname, n_w in (("wins_1k", WIN_1K_COUNT), ("wins_14k", WIN_14K_COUNT)):
        spark.range(0, n_w, 1, 4).selectExpr(
            "CAST(id AS INT) AS win_id",
            f"timestamp_seconds({lo_s} + CAST((id * {span}) / {n_w} AS BIGINT)) AS win_ts",
        ).createOrReplaceTempView(vname)


def bench_window_query(spark: SparkSession, spec: BenchSpec) -> None:
    sql_pq = (
        f"SELECT /*+ BROADCAST(w) */ w.win_id, COUNT(*) AS c, SUM(t.gas) AS sg, AVG(t.gas) AS ag, MIN(t.gas) AS mng, MAX(t.gas) AS mxg "
        f"FROM eth_pq t JOIN {spec.win_view} w ON t.block_ts >= w.win_ts - INTERVAL {spec.half_sec} SECONDS "
        f"AND t.block_ts < w.win_ts + INTERVAL {spec.half_sec} SECONDS GROUP BY w.win_id"
    )
    rb = run_timed(spark, sql_pq, ModeCfg(eager="false", prefix="false")) if spec.include_rb_only == "yes" else None
    eg = run_timed(spark, sql_pq, ModeCfg(eager="true", prefix="false"))
    px = run_timed(spark, sql_pq, ModeCfg(eager="true", prefix="true"))
    lq = run_timed(spark, sql_pq.replace("FROM eth_pq t", "FROM eth_liq t"), ModeCfg(eager="true", prefix="true"))
    if "RangePrefixAgg" not in px.plan or "Generate" in px.plan or "RangePrefixAgg" not in lq.plan:
        raise RuntimeError(f"Expected RangePrefixAgg with 0 Explode in plan:\n{px.plan}")
    if (rb and rb.sha != px.sha) or eg.sha != px.sha or lq.sha != px.sha or eg.rows != px.rows:
        raise RuntimeError(f"{spec.label} SHA mismatch eg={eg.sha} px={px.sha} lq={lq.sha}")
    rb_ms = rb.warm_ms if rb else 0.0
    print(f"{spec.label} rows={px.rows} rb_warm_ms={rb_ms:.1f} eager_warm_ms={eg.warm_ms:.1f} prefix_pq_cold_ms={px.cold_ms:.1f} prefix_pq_warm_ms={px.warm_ms:.1f} prefix_liq_warm_ms={lq.warm_ms:.1f} vs_eager={eg.warm_ms / max(px.warm_ms, MIN_DENOM_MS):.2f}x vs_rb={rb_ms / max(px.warm_ms, MIN_DENOM_MS):.2f}x sha={px.sha}")


def _check_adv_case(spark: SparkSession, name: str, sql: str) -> None:
    ref = run_timed(spark, sql, ModeCfg(eager="true", prefix="false"))
    px = run_timed(spark, sql, ModeCfg(eager="true", prefix="true"))
    if ref.sha != px.sha or ref.rows != px.rows or "RangePrefixAgg" not in px.plan:
        raise RuntimeError(f"{name} FAILED ref={ref.sha}/{ref.rows} px={px.sha}/{px.rows}")
    print(f"{name} PASS rows={px.rows} warm_ms={px.warm_ms:.1f} sha={px.sha}")


def verify_adversarial(spark: SparkSession) -> None:
    spark.sql("SELECT block_ts, CASE WHEN block_number % 2 = 0 THEN NULL ELSE gas END AS gas FROM eth_pq").createOrReplaceTempView("eth_nulls")
    _check_adv_case(spark, "ADV_NULL_ALL6", "SELECT /*+ BROADCAST(w) */ w.win_id, COUNT(*), COUNT(t.gas), SUM(t.gas), AVG(t.gas), MIN(t.gas), MAX(t.gas) FROM eth_nulls t JOIN wins_14k w ON t.block_ts >= w.win_ts - INTERVAL 60 SECONDS AND t.block_ts < w.win_ts + INTERVAL 60 SECONDS GROUP BY w.win_id")
    _check_adv_case(spark, "ADV_NON_UNIQUE_GRP", "SELECT /*+ BROADCAST(w) */ hour(w.win_ts) AS hr, COUNT(*), SUM(t.gas), MIN(t.gas), MAX(t.gas) FROM eth_pq t JOIN wins_14k w ON t.block_ts >= w.win_ts - INTERVAL 300 SECONDS AND t.block_ts < w.win_ts + INTERVAL 300 SECONDS GROUP BY hour(w.win_ts)")
    _check_adv_case(spark, "ADV_STRICT_BOUNDS", "SELECT /*+ BROADCAST(w) */ w.win_id, COUNT(*), SUM(t.gas) FROM eth_pq t JOIN wins_14k w ON t.block_ts > w.win_ts - INTERVAL 120 SECONDS AND t.block_ts <= w.win_ts + INTERVAL 120 SECONDS GROUP BY w.win_id")


def run_suite(spark: SparkSession) -> None:
    register_tables(spark)
    bench_window_query(spark, BenchSpec(label="B4_1440_5M", win_view="wins_1k", half_sec=HALF_5M_SEC, include_rb_only="yes"))
    bench_window_query(spark, BenchSpec(label="B4_14K_5M", win_view="wins_14k", half_sec=HALF_5M_SEC, include_rb_only="no"))
    bench_window_query(spark, BenchSpec(label="B4_14K_30M", win_view="wins_14k", half_sec=HALF_30M_SEC, include_rb_only="no"))
    verify_adversarial(spark)


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        run_suite(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
