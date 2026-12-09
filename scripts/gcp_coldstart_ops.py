"""Ephemeral GCE Spot VM + custom golden image helpers for cold-start benchmarking (#6)."""

import os
import socket
import subprocess
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass

from cloud_guard import require_cloud_spend
from demo_net import CONNECT_TIMEOUT_S

GCP_PROJECT = 'gen-lang-client-0006564151'
GCP_ZONE = 'us-central1-a'
MACHINE_TYPE = 'n2d-standard-4'
FIREWALL_RULE = 'fp-bench-grpc'
GOLD_IMAGE = 'fp-bench-img'
GRPC_PORT = 15002
BOOT_POLL_INTERVAL_S = 2
BOOT_TIMEOUT_S = 600
TIER_C_VM = 'fp-bench-c'
TIER_B_VM = 'fp-bench-b'
BASE_VM_FLAGS = (
    f'--zone={GCP_ZONE}',
    f'--machine-type={MACHINE_TYPE}',
    '--provisioning-model=SPOT',
    '--instance-termination-action=DELETE',
    '--tags=fp-bench',
    '--boot-disk-size=25GB',
    '--boot-disk-type=pd-ssd',
)

_STARTUP_SCRIPT = """#!/bin/bash
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
apt-get update -y
apt-get install -y openjdk-17-jre-headless curl ca-certificates
mkdir -p /opt/spark /root/.ivy2
curl -fsSL "https://archive.apache.org/dist/spark/spark-4.0.2/spark-4.0.2-bin-hadoop3.tgz" \\
  | tar -xz -C /opt/spark --strip-components=1
java -Xshare:dump -XX:SharedArchiveFile=/opt/spark/conf/appcds.jsa -version || true
cat > /etc/systemd/system/flashpoint-bench.service <<'UNIT'
[Unit]
Description=Flashpoint Coldstart Bench Spark Connect
After=network-online.target
[Service]
Type=simple
Environment=HOME=/root
Environment=SPARK_HOME=/opt/spark
ExecStart=/opt/spark/bin/spark-submit --master "local[*]" --class org.apache.spark.sql.connect.service.SparkConnectServer --packages org.apache.spark:spark-connect_2.13:4.0.2 --conf spark.connect.grpc.binding.port=15002 --conf spark.driver.bindAddress=0.0.0.0 --conf spark.driver.extraJavaOptions=-XX:SharedArchiveFile=/opt/spark/conf/appcds.jsa
Restart=on-failure
RestartSec=3
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable flashpoint-bench
systemctl start flashpoint-bench
"""


@dataclass(frozen=True, kw_only=True)
class GceBenchTimings:
    tier_c_s: float
    tier_b_s: float
    tier_a_s: float


def _gcloud_run(args: list[str]) -> None:
    subprocess.run(['gcloud', *args, f'--project={GCP_PROJECT}', '--quiet'], check=True)


def _gcloud_out(args: list[str]) -> str:
    return subprocess.check_output(
        ['gcloud', *args, f'--project={GCP_PROJECT}', '--quiet'], text=True
    ).strip()


def _wait_grpc(ip: str) -> None:
    deadline = time.perf_counter() + BOOT_TIMEOUT_S
    while time.perf_counter() < deadline:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.settimeout(CONNECT_TIMEOUT_S)
            if sock.connect_ex((ip, GRPC_PORT)) == 0:
                return
        time.sleep(BOOT_POLL_INTERVAL_S)
    raise RuntimeError(f'{ip}:{GRPC_PORT} did not become reachable within {BOOT_TIMEOUT_S}s')


def _create_vm(name: str, image_arg: str, script_path: str) -> str:
    extra = ['--metadata-from-file', f'startup-script={script_path}'] if script_path else []
    _gcloud_run(['compute', 'instances', 'create', name, *BASE_VM_FLAGS, *image_arg.split(), *extra])
    fmt = '--format=value(networkInterfaces[0].accessConfigs[0].natIP)'
    return _gcloud_out(['compute', 'instances', 'describe', name, f'--zone={GCP_ZONE}', fmt])


def _cleanup_resources() -> None:
    cmds = [
        ['compute', 'instances', 'delete', TIER_C_VM, f'--zone={GCP_ZONE}'],
        ['compute', 'instances', 'delete', TIER_B_VM, f'--zone={GCP_ZONE}'],
        ['compute', 'images', 'delete', GOLD_IMAGE],
        ['compute', 'firewall-rules', 'delete', FIREWALL_RULE],
    ]
    for args in cmds:
        subprocess.run(
            ['gcloud', *args, f'--project={GCP_PROJECT}', '--quiet'], stderr=subprocess.DEVNULL
        )


def _bench_tier_c_and_bake(script_path: str, probe_fn: Callable[[str], float]) -> float:
    t0 = time.perf_counter()
    ip_c = _create_vm(TIER_C_VM, '--image-family=debian-12 --image-project=debian-cloud', script_path)
    _wait_grpc(ip_c)
    probe_fn(f'sc://{ip_c}:{GRPC_PORT}')
    tier_c_s = round(time.perf_counter() - t0, 2)
    _gcloud_run(['compute', 'instances', 'stop', TIER_C_VM, f'--zone={GCP_ZONE}'])
    _gcloud_run(['compute', 'images', 'create', GOLD_IMAGE, f'--source-disk={TIER_C_VM}', f'--source-disk-zone={GCP_ZONE}'])
    _gcloud_run(['compute', 'instances', 'delete', TIER_C_VM, f'--zone={GCP_ZONE}'])
    return tier_c_s


def _run_bench(script_path: str, probe_fn: Callable[[str], float]) -> GceBenchTimings:
    _gcloud_run(['compute', 'firewall-rules', 'create', FIREWALL_RULE, '--allow=tcp:15002', '--target-tags=fp-bench'])
    tier_c_s = _bench_tier_c_and_bake(script_path, probe_fn)
    t1 = time.perf_counter()
    ip_b = _create_vm(TIER_B_VM, f'--image={GOLD_IMAGE}', '')
    _wait_grpc(ip_b)
    lat_b = probe_fn(f'sc://{ip_b}:{GRPC_PORT}')
    tier_b_s = round(time.perf_counter() - t1, 2)
    return GceBenchTimings(tier_c_s=tier_c_s, tier_b_s=tier_b_s, tier_a_s=lat_b)


def _guarded_bench(script_path: str, probe_fn: Callable[[str], float]) -> GceBenchTimings:
    try:
        return _run_bench(script_path, probe_fn)
    finally:
        os.unlink(script_path)
        _cleanup_resources()


def run_gcp_coldstart_ladder(probe_fn: Callable[[str], float]) -> GceBenchTimings:
    """Provision ephemeral Tier C + baked Tier B Spot VMs, measure 1st/warm SQL, and destroy."""
    require_cloud_spend('GCP cold-start benchmark')
    with tempfile.NamedTemporaryFile('w', suffix='.sh', delete=False) as tf:
        tf.write(_STARTUP_SCRIPT)
        script_path = tf.name
    return _guarded_bench(script_path, probe_fn)
