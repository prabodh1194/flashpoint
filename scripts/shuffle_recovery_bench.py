#!/usr/bin/env python3
"""Benchmark #77: True MID-QUERY OS SIGKILL on 2-worker Spark Standalone + durable shuffle manifests."""

import json
import os
import shutil
import signal
import subprocess
import threading
import time
import urllib.request
from dataclasses import dataclass

from local_cluster import EXT_JAR, MASTER_PORT, ClusterProcs, boot_standalone_cluster, stop_cluster_procs
from local_spark import build_local_spark, run_parquet_views_sql, run_timed_spark_sql, write_bench_report
from pyspark.sql import SparkSession
from torture_suite.datasets import ETH_ADDRS_PQ, ETH_SPARK_PQ, ensure_real_hf_shards

WORK_DIR = '/tmp/flashpoint-sigkill-bench'
DURABLE_DIR = f'{WORK_DIR}/durable-manifests'
DRIVER_PORT = 17078
SPARK_UI_PORT = 14040
PARTITIONS = 16
MIN_MANIFESTS_TO_KILL = 6
KILL_POLL_S = 0.02
KILL_WAIT_MAX_S = 20.0
ETH_VIEWS = {'eth_tx': ETH_SPARK_PQ, 'eth_addrs': ETH_ADDRS_PQ}

MID_KILL_SQL = (
    'WITH agg1 AS (SELECT to_address, block_number, COUNT(*) AS c, SUM(gas) AS g '
    'FROM eth_tx WHERE to_address IS NOT NULL GROUP BY to_address, block_number), '
    'agg2 AS (SELECT a.to_address, SUM(a.c) AS tx_cnt, SUM(a.g) AS total_gas '
    'FROM agg1 a JOIN eth_addrs d ON a.to_address = d.addr GROUP BY a.to_address) '
    'SELECT to_address, tx_cnt, total_gas FROM agg2 ORDER BY tx_cnt DESC, to_address ASC LIMIT 10'
)

CLUSTER_CONF = {
    'spark.driver.host': '127.0.0.1',
    'spark.driver.bindAddress': '127.0.0.1',
    'spark.driver.port': str(DRIVER_PORT),
    'spark.ui.port': str(SPARK_UI_PORT),
    'spark.driver.extraClassPath': EXT_JAR,
    'spark.executor.extraClassPath': EXT_JAR,
    'spark.plugins': 'io.flashpoint.FlashpointNvmePlugin',
    'spark.shuffle.sort.io.plugin.class': 'io.flashpoint.FlashpointShuffleDataIO',
    'spark.flashpoint.nvmeDir': DURABLE_DIR,
    'spark.flashpoint.shuffle.durableUri': f'file://{DURABLE_DIR}',
    'spark.flashpoint.shuffle.asyncFlushMinBytes': '4096',
    'spark.sql.autoBroadcastJoinThreshold': '-1',
    'spark.executor.memory': '1g',
}


@dataclass(frozen=True, kw_only=True)
class KillEvent:
    killed_at_s: float
    returncode: int
    manifests_at_kill: int


@dataclass(frozen=True, kw_only=True)
class SigkillResult:
    clean_ms: float
    midkill_ms: float
    killed_offset_ms: float
    killed_pid: int
    killed_rc: int
    manifests_at_kill: int
    manifests_total: int
    max_stage_attempts: int
    parity_sha: str


def _count_manifests() -> int:
    total = 0
    for _, _, fnames in os.walk(DURABLE_DIR):
        total += sum(1 for f in fnames if f == 'shuffle.manifest')
    return total


def _fetch_max_stage_attempts() -> int:
    with urllib.request.urlopen(f'http://127.0.0.1:{SPARK_UI_PORT}/api/v1/applications', timeout=5) as r:
        app_id = json.load(r)[0]['id']
    with urllib.request.urlopen(f'http://127.0.0.1:{SPARK_UI_PORT}/api/v1/applications/{app_id}/stages', timeout=5) as r:
        stages = json.load(r)
    attempts = [int(s['attemptId']) + 1 for s in stages]
    return max(attempts) if attempts else 1


def _poll_manifest_threshold() -> int:
    deadline = time.perf_counter() + KILL_WAIT_MAX_S
    while time.perf_counter() < deadline:
        cnt = _count_manifests()
        if cnt >= MIN_MANIFESTS_TO_KILL:
            return cnt
        time.sleep(KILL_POLL_S)
    return 0


def _watch_and_kill(worker2: subprocess.Popen, out_box: list[KillEvent]) -> None:
    cnt = _poll_manifest_threshold()
    if cnt >= MIN_MANIFESTS_TO_KILL:
        os.kill(worker2.pid, signal.SIGKILL)
        rc = worker2.wait(timeout=5)
        out_box.append(KillEvent(killed_at_s=time.perf_counter(), returncode=rc, manifests_at_kill=cnt))


def _open_cluster_session() -> SparkSession:
    os.environ['SPARK_LOCAL_IP'] = '127.0.0.1'
    spark = build_local_spark('fp-midquery-sigkill', PARTITIONS, CLUSTER_CONF, master=f'spark://127.0.0.1:{MASTER_PORT}')
    spark.read.parquet(ETH_SPARK_PQ).createOrReplaceTempView('eth_tx')
    spark.read.parquet(ETH_ADDRS_PQ).createOrReplaceTempView('eth_addrs')
    return spark


def _run_mid_query_sigkill(procs: ClusterProcs, clean_sha: str, clean_ms: float) -> SigkillResult:
    spark, kill_box = _open_cluster_session(), []
    killer = threading.Thread(target=_watch_and_kill, args=(procs.worker2, kill_box), daemon=True)
    t_start = time.perf_counter()
    killer.start()
    mid, t_end = run_timed_spark_sql(spark, MID_KILL_SQL), time.perf_counter()
    killer.join(timeout=2)
    attempts = _fetch_max_stage_attempts()
    spark.stop()
    if not kill_box or kill_box[0].killed_at_s >= t_end or mid.sha != clean_sha or attempts > 1:
        raise RuntimeError(f'SIGKILL failed: box={kill_box} sha={mid.sha}!={clean_sha} att={attempts}')
    ev = kill_box[0]
    return SigkillResult(
        clean_ms=clean_ms, midkill_ms=mid.elapsed_ms, killed_offset_ms=round((ev.killed_at_s - t_start) * 1000.0, 1),
        killed_pid=procs.worker2.pid, killed_rc=ev.returncode, manifests_at_kill=ev.manifests_at_kill,
        manifests_total=_count_manifests(), max_stage_attempts=attempts, parity_sha=mid.sha,
    )


def _format_report(r: SigkillResult) -> list[str]:
    return [
        '# Track B: True Mid-Query OS SIGKILL & Durable Shuffle Recovery (#77)',
        '',
        'Executed on a **real 2-worker Spark 4.0.2 Standalone cluster** over `787,722` real HF Ethereum mainnet txs (`FlashpointShuffleDataIO` + `FlashpointNvmePlugin`).',
        '',
        '| Metric | Measured Value |',
        '|---|---|',
        f'| Clean Local Baseline Latency | **{r.clean_ms} ms** |',
        f'| Mid-Query `SIGKILL` Fired At | **+{r.killed_offset_ms} ms** into active query (`kill -9` PID `{r.killed_pid}`, exit `{r.killed_rc}`, `{r.manifests_at_kill}` manifests flushed) |',
        f'| Mid-Query `SIGKILL` Total Query Wall Time | **{r.midkill_ms} ms** (completed inside same Spark job) |',
        f'| Total Durable Shuffle Manifests Written | **{r.manifests_total}** (`shuffle.manifest` files in `{DURABLE_DIR}`) |',
        f'| Max Stage Attempts Observed (Spark UI API) | **{r.max_stage_attempts}** |',
        f'| Exact SHA-256 Parity (Clean vs Mid-Query `SIGKILL`) | `{r.parity_sha}` (identical) |',
        '',
    ]


def _run_guarded(procs: ClusterProcs, clean_sha: str, clean_ms: float) -> SigkillResult:
    try:
        return _run_mid_query_sigkill(procs, clean_sha, clean_ms)
    finally:
        stop_cluster_procs(procs)


def main() -> None:
    ensure_real_hf_shards()
    clean_conf = {'spark.driver.extraClassPath': EXT_JAR, 'spark.sql.autoBroadcastJoinThreshold': '-1'}
    clean = run_parquet_views_sql('fp-clean-baseline', PARTITIONS, ETH_VIEWS, MID_KILL_SQL, clean_conf)
    shutil.rmtree(WORK_DIR, ignore_errors=True)
    os.makedirs(DURABLE_DIR, exist_ok=True)
    res = _run_guarded(boot_standalone_cluster(WORK_DIR), clean.sha, clean.elapsed_ms)
    write_bench_report('shuffle-recovery.md', _format_report(res))


if __name__ == '__main__':
    main()
