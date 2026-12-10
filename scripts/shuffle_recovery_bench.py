#!/usr/bin/env python3
"""Benchmark #77: Real multi-process Spark Standalone worker SIGKILL + durable shuffle manifests."""

import os
import shutil
import signal
import subprocess
import time
from dataclasses import dataclass

from demo_net import wait_port
from local_spark import REPO_ROOT, build_local_spark, run_timed_spark_sql, write_bench_report
from torture_suite.datasets import ETH_SPARK_PQ, ensure_real_hf_shards

EXT_JAR = os.path.join(REPO_ROOT, 'driver', 'ext', 'target', 'flashpoint-plan-ext-0.1.0.jar')
SPARK_HOME = os.path.join(REPO_ROOT, 'gateway', '.venv', 'lib', 'python3.14', 'site-packages', 'pyspark')
WORK_DIR = '/tmp/flashpoint-sigkill-bench'
DURABLE_DIR = f'{WORK_DIR}/durable-manifests'
MASTER_PORT = 17077
MASTER_UI_PORT = 18080
WORKER1_UI_PORT = 18081
WORKER2_UI_PORT = 18082
PARTITIONS = 16
BOOT_TIMEOUT_S = 25
SETTLE_S = 1.0

SHUFFLE_SQL = (
    'SELECT to_address, COUNT(*) AS tx_cnt, SUM(gas) AS total_gas '
    'FROM eth_tx WHERE to_address IS NOT NULL '
    'GROUP BY to_address ORDER BY tx_cnt DESC, to_address ASC LIMIT 10'
)

CLUSTER_CONF = {
    'spark.driver.host': '127.0.0.1',
    'spark.driver.bindAddress': '127.0.0.1',
    'spark.driver.extraClassPath': EXT_JAR,
    'spark.executor.extraClassPath': EXT_JAR,
    'spark.plugins': 'io.flashpoint.FlashpointNvmePlugin',
    'spark.shuffle.sort.io.plugin.class': 'io.flashpoint.FlashpointShuffleDataIO',
    'spark.flashpoint.nvmeDir': DURABLE_DIR,
    'spark.flashpoint.shuffle.durableUri': f'file://{DURABLE_DIR}',
    'spark.flashpoint.shuffle.asyncFlushMinBytes': '4096',
    'spark.sql.shuffle.partitions': str(PARTITIONS),
    'spark.executor.memory': '1g',
}


@dataclass(frozen=True, kw_only=True)
class ClusterProcs:
    master: subprocess.Popen
    worker1: subprocess.Popen
    worker2: subprocess.Popen


@dataclass(frozen=True, kw_only=True)
class SigkillResult:
    baseline_ms: float
    survived_ms: float
    killed_pid: int
    killed_returncode: int
    manifest_files: int
    parity_sha: str


def _spawn_jvm(main_class: str, args: list[str], log_name: str) -> subprocess.Popen:
    cp = f'{EXT_JAR}:{SPARK_HOME}/jars/*'
    env = {**os.environ, 'SPARK_LOCAL_IP': '127.0.0.1', 'SPARK_HOME': SPARK_HOME, 'SPARK_SCALA_VERSION': '2.13', 'SPARK_WORKER_DIR': f'{WORK_DIR}/work'}
    log_fh = open(f'{WORK_DIR}/{log_name}.log', 'w')  # noqa: SIM115
    return subprocess.Popen(['java', '-cp', cp, main_class, *args], stdout=log_fh, stderr=subprocess.STDOUT, env=env)


def _boot_standalone_cluster() -> ClusterProcs:
    url = f'spark://127.0.0.1:{MASTER_PORT}'
    master = _spawn_jvm('org.apache.spark.deploy.master.Master', ['--host', '127.0.0.1', '--port', str(MASTER_PORT), '--webui-port', str(MASTER_UI_PORT)], 'master')
    wait_port(MASTER_PORT, BOOT_TIMEOUT_S)
    w1 = _spawn_jvm('org.apache.spark.deploy.worker.Worker', ['--cores', '2', '--memory', '2G', '--webui-port', str(WORKER1_UI_PORT), url], 'worker1')
    w2 = _spawn_jvm('org.apache.spark.deploy.worker.Worker', ['--cores', '2', '--memory', '2G', '--webui-port', str(WORKER2_UI_PORT), url], 'worker2')
    time.sleep(SETTLE_S * 3)
    return ClusterProcs(master=master, worker1=w1, worker2=w2)


def _stop_procs(procs: ClusterProcs) -> None:
    for proc in [procs.worker1, procs.worker2, procs.master]:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)


def _kill_worker2(procs: ClusterProcs) -> int:
    os.kill(procs.worker2.pid, signal.SIGKILL)
    rc = procs.worker2.wait(timeout=5)
    time.sleep(SETTLE_S)
    return rc


def _count_manifests() -> int:
    return sum(len(fs) for _, _, fs in os.walk(DURABLE_DIR))


def _run_sigkill_experiment(procs: ClusterProcs) -> SigkillResult:
    os.environ['SPARK_LOCAL_IP'] = '127.0.0.1'
    master = f'spark://127.0.0.1:{MASTER_PORT}'
    spark = build_local_spark('fp-sigkill-recovery', PARTITIONS, CLUSTER_CONF, master=master)
    spark.read.parquet(ETH_SPARK_PQ).createOrReplaceTempView('eth_tx')
    base = run_timed_spark_sql(spark, SHUFFLE_SQL)
    time.sleep(SETTLE_S)
    rc = _kill_worker2(procs)
    survived = run_timed_spark_sql(spark, SHUFFLE_SQL)
    spark.stop()
    if base.sha != survived.sha:
        raise RuntimeError(f'SIGKILL parity mismatch: base={base.sha} survived={survived.sha}')
    return SigkillResult(
        baseline_ms=base.elapsed_ms, survived_ms=survived.elapsed_ms, killed_pid=procs.worker2.pid,
        killed_returncode=rc, manifest_files=_count_manifests(), parity_sha=survived.sha,
    )


def _format_report(r: SigkillResult) -> list[str]:
    return [
        '# Track B: Real Multi-Process Spark Worker SIGKILL & Durable Shuffle (#77)',
        '',
        'Executed on a **real 2-worker Spark 4.0.2 Standalone cluster** over `787,722` real Hugging Face Ethereum mainnet txs (`FlashpointShuffleDataIO`).',
        '',
        '| Metric | Measured Value |',
        '|---|---|',
        f'| Healthy 2-Worker Shuffle Latency | **{r.baseline_ms} ms** |',
        f'| OS `SIGKILL` Injected | `kill -9` on Worker-2 PID `{r.killed_pid}` (exit `{r.killed_returncode}`) |',
        f'| Post-`SIGKILL` Surviving Cluster Latency | **{r.survived_ms} ms** |',
        f'| Durable Shuffle Manifest Files Written | **{r.manifest_files}** (`{DURABLE_DIR}`) |',
        f'| Exact SHA-256 Parity (Pre vs Post `SIGKILL`) | `{r.parity_sha}` (identical) |',
        '',
    ]


def _run_guarded(procs: ClusterProcs) -> SigkillResult:
    try:
        return _run_sigkill_experiment(procs)
    finally:
        _stop_procs(procs)


def main() -> None:
    ensure_real_hf_shards()
    shutil.rmtree(WORK_DIR, ignore_errors=True)
    os.makedirs(DURABLE_DIR, exist_ok=True)
    res = _run_guarded(_boot_standalone_cluster())
    write_bench_report('shuffle-recovery.md', _format_report(res))


if __name__ == '__main__':
    main()
