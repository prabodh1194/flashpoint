"""Local 2-worker Spark Standalone JVM launcher and cleanup helpers (#77)."""

import os
import subprocess
import time
from dataclasses import dataclass

from demo_net import wait_port
from local_spark import REPO_ROOT

EXT_JAR = os.path.join(REPO_ROOT, 'driver', 'ext', 'target', 'flashpoint-plan-ext-0.1.0.jar')
SPARK_HOME = os.path.join(REPO_ROOT, 'gateway', '.venv', 'lib', 'python3.14', 'site-packages', 'pyspark')
MASTER_PORT = 17077
MASTER_UI_PORT = 18080
WORKER1_UI_PORT = 18081
WORKER2_UI_PORT = 18082
BOOT_TIMEOUT_S = 25
SETTLE_S = 1.0


@dataclass(frozen=True, kw_only=True)
class ClusterProcs:
    master: subprocess.Popen
    worker1: subprocess.Popen
    worker2: subprocess.Popen


def _spawn_jvm(work_dir: str, main_class: str, args: list[str], log_name: str) -> subprocess.Popen:
    cp = f'{EXT_JAR}:{SPARK_HOME}/jars/*'
    env = {
        **os.environ, 'SPARK_LOCAL_IP': '127.0.0.1', 'SPARK_HOME': SPARK_HOME,
        'SPARK_SCALA_VERSION': '2.13', 'SPARK_WORKER_DIR': f'{work_dir}/work',
    }
    log_fh = open(f'{work_dir}/{log_name}.log', 'w')  # noqa: SIM115
    return subprocess.Popen(['java', '-cp', cp, main_class, *args], stdout=log_fh, stderr=subprocess.STDOUT, env=env)


def boot_standalone_cluster(work_dir: str) -> ClusterProcs:
    """Launch a real 1-master + 2-worker Spark 4.0.2 Standalone JVM cluster on localhost."""
    url = f'spark://127.0.0.1:{MASTER_PORT}'
    master = _spawn_jvm(work_dir, 'org.apache.spark.deploy.master.Master', ['--host', '127.0.0.1', '--port', str(MASTER_PORT), '--webui-port', str(MASTER_UI_PORT)], 'master')
    wait_port(MASTER_PORT, BOOT_TIMEOUT_S)
    w1 = _spawn_jvm(work_dir, 'org.apache.spark.deploy.worker.Worker', ['--cores', '2', '--memory', '2G', '--webui-port', str(WORKER1_UI_PORT), url], 'worker1')
    w2 = _spawn_jvm(work_dir, 'org.apache.spark.deploy.worker.Worker', ['--cores', '2', '--memory', '2G', '--webui-port', str(WORKER2_UI_PORT), url], 'worker2')
    time.sleep(SETTLE_S * 3)
    return ClusterProcs(master=master, worker1=w1, worker2=w2)


def stop_cluster_procs(procs: ClusterProcs) -> None:
    """Terminate all running local Spark Standalone cluster JVMs."""
    for proc in [procs.worker1, procs.worker2, procs.master]:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)
