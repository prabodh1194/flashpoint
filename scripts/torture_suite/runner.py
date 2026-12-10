"""Execute 3-run median stock vs Flashpoint engine benchmarks on real HF ETH + StackOverflow (#81)."""

import os
import sys
from dataclasses import dataclass

from local_spark import REPO_ROOT, run_median_probe, spawn_probe_cmd
from torture_suite.datasets import ETH_ADDRS_PQ, ETH_SPARK_PQ, ETH_TS_WINDOWS_PQ, SO_A_PQ, SO_Q_PQ

GATEWAY_DIR = os.path.join(REPO_ROOT, 'gateway')
if GATEWAY_DIR not in sys.path:
    sys.path.insert(0, GATEWAY_DIR)

from planner.ast_rewriter import rewrite_sql_splitjoin  # noqa: E402

EXT_JAR = os.path.join(REPO_ROOT, 'driver', 'ext', 'target', 'flashpoint-plan-ext-0.1.0.jar')
SPARK_PARTITIONS = 16
MEDIAN_ITERS = 3
ETH_HOT_THRESHOLD = 5_000

ETH_RANGE_SQL = (
    'SELECT /*+ BROADCAST(w) */ w.center_ts, COUNT(*) AS tx_cnt, '
    'ROUND(AVG(t.gas_price - w.avg_hr_gas), 2) AS gas_delta '
    'FROM eth_tx t JOIN eth_ts_windows w '
    'ON t.block_ts >= w.center_ts - INTERVAL 30 MINUTES AND t.block_ts < w.center_ts + INTERVAL 30 MINUTES '
    'GROUP BY w.center_ts ORDER BY w.center_ts ASC LIMIT 15'
)
ETH_SKEW_SQL = (
    'SELECT a.addr, COUNT(*) AS tx_cnt, SUM(t.gas) AS total_gas '
    'FROM eth_tx t JOIN eth_addrs a ON t.to_address = a.addr '
    'GROUP BY a.addr ORDER BY tx_cnt DESC, a.addr ASC LIMIT 10'
)
SO_GRAPH_SQL = (
    'SELECT q.owner_id, COUNT(*) AS ans_cnt, SUM(a.a_score) AS total_score '
    'FROM so_answers a JOIN so_questions q ON a.qid = q.qid '
    'WHERE q.owner_id IS NOT NULL GROUP BY q.owner_id ORDER BY ans_cnt DESC, q.owner_id ASC LIMIT 15'
)

TORTURE_VIEWS = {
    'eth_tx': ETH_SPARK_PQ, 'eth_addrs': ETH_ADDRS_PQ,
    'eth_ts_windows': ETH_TS_WINDOWS_PQ, 'so_questions': SO_Q_PQ, 'so_answers': SO_A_PQ,
}
STOCK_RANGE_CONF = {'spark.sql.adaptive.enabled': 'true'}
FP_RANGE_CONF = {
    'spark.jars': EXT_JAR, 'spark.driver.extraClassPath': EXT_JAR,
    'spark.sql.extensions': 'io.flashpoint.FlashpointPlanExtensions',
    'spark.flashpoint.rangeEquiJoin': 'true', 'spark.sql.adaptive.enabled': 'true',
}
STOCK_AQE_CONF = {'spark.sql.adaptive.enabled': 'true', 'spark.sql.autoBroadcastJoinThreshold': '-1'}
FP_AQORA_CONF = {
    'spark.jars': EXT_JAR, 'spark.driver.extraClassPath': EXT_JAR,
    'spark.sql.extensions': 'io.flashpoint.FlashpointPlanExtensions',
    'spark.sql.adaptive.enabled': 'true', 'spark.sql.autoBroadcastJoinThreshold': '-1',
    'spark.flashpoint.aqoraHashMb': '128',
}


@dataclass(frozen=True, kw_only=True)
class ProbeMetrics:
    median_ms: float
    sha: str
    plan_tag: str


@dataclass(frozen=True, kw_only=True)
class TortureResult:
    name: str
    mechanism: str
    stock_ms: float
    fp_ms: float
    speedup_x: float
    plan_proof: str
    parity_sha: str


def _plan_tag(plan_str: str, full_out: str) -> str:
    if '_fp_bkt_l' in plan_str:
        return 'RangeBucket(_fp_bkt_l)'
    if '[FP-AQORA]' in full_out:
        return 'ShuffledHashJoin([FP-AQORA])'
    if 'BroadcastNestedLoopJoin' in plan_str:
        return 'BroadcastNestedLoopJoin'
    if 'SortMergeJoin' in plan_str:
        return 'SortMergeJoin'
    return 'BroadcastHashJoin'


def run_single_probe(case: str) -> None:
    """Isolated-JVM subprocess entrypoint for one torture case (3-run median + EXPLAIN)."""
    sql_map = {
        'eth_range_stock': ETH_RANGE_SQL, 'eth_range_fp': ETH_RANGE_SQL,
        'eth_skew_stock': ETH_SKEW_SQL,
        'eth_skew_fp': rewrite_sql_splitjoin(ETH_SKEW_SQL, threshold=ETH_HOT_THRESHOLD).sql,
        'so_graph_stock': SO_GRAPH_SQL, 'so_graph_fp': SO_GRAPH_SQL,
    }
    conf_map = {
        'eth_range_stock': STOCK_RANGE_CONF, 'eth_range_fp': FP_RANGE_CONF,
        'eth_skew_stock': STOCK_AQE_CONF, 'eth_skew_fp': STOCK_AQE_CONF,
        'so_graph_stock': STOCK_AQE_CONF, 'so_graph_fp': FP_AQORA_CONF,
    }
    res = run_median_probe(f'fp-{case}', SPARK_PARTITIONS, TORTURE_VIEWS, sql_map[case], conf_map[case], iters=MEDIAN_ITERS)
    tag = _plan_tag(res.plan_text, '')
    print(f'PROBE|{res.median_ms}|{res.sha}|{tag}')


def _parse_probe(out: str) -> ProbeMetrics:
    line = [ln for ln in out.splitlines() if ln.startswith('PROBE|')][-1]
    _, med, sha, tag = line.split('|')
    if '[FP-AQORA]' in out:
        tag = 'ShuffledHashJoin([FP-AQORA])'
    return ProbeMetrics(median_ms=float(med), sha=sha, plan_tag=tag)


def _compare(bench_script: str, name: str, mech: str, stock_k: str, fp_k: str) -> TortureResult:
    st = _parse_probe(spawn_probe_cmd(bench_script, stock_k))
    fp = _parse_probe(spawn_probe_cmd(bench_script, fp_k))
    if st.sha != fp.sha:
        raise RuntimeError(f'Parity mismatch on {name}: stock={st.sha} fp={fp.sha}')
    return TortureResult(
        name=name, mechanism=mech, stock_ms=st.median_ms, fp_ms=fp.median_ms,
        speedup_x=round(st.median_ms / fp.median_ms, 2),
        plan_proof=f'{st.plan_tag} -> {fp.plan_tag}', parity_sha=fp.sha,
    )


def run_torture_suite(bench_script: str) -> list[TortureResult]:
    """Run all real Hugging Face ETH + StackOverflow torture cases in isolated JVMs."""
    r1 = _compare(bench_script, 'HF ETH Mainnet ±30m Range (787K real txs)', 'Scala RangeBucketOptimizerRule', 'eth_range_stock', 'eth_range_fp')
    if 'RangeBucket' not in r1.plan_proof:
        raise RuntimeError(f'RangeBucketOptimizerRule did NOT fire: {r1.plan_proof}')
    r2 = _compare(bench_script, 'HF ETH Mainnet 11,079:1 Skew (787K real txs)', 'gateway.planner SplitJoin AST', 'eth_skew_stock', 'eth_skew_fp')
    r3 = _compare(bench_script, 'HF StackOverflow 1M Q×A Graph (390 MB Parquet)', 'Scala AqoraBushyJoinOrderRule', 'so_graph_stock', 'so_graph_fp')
    if 'FP-AQORA' not in r3.plan_proof:
        raise RuntimeError(f'AqoraBushyJoinOrderRule did NOT fire on SO graph: {r3.plan_proof}')
    return [r1, r2, r3]
