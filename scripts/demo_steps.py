"""Spark Connect, seeding, and gateway boot steps for the local e2e demo."""

import json
import os
import subprocess

from demo_net import die, http_json, ok, port_open, read_env, say, wait_port, warn

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
GATEWAY = os.path.join(ROOT, 'gateway')
VENV_PY = os.path.join(GATEWAY, '.venv', 'bin', 'python')
LOG_DIR = '/tmp/flashpoint-demo'
DATA_DIR = read_env('FLASHPOINT_DATA_DIR', '/tmp/spark-data')

GRPC_PORT = 15002
SPARK_UI_PORT = 4040
GATEWAY_PORT = int(read_env('FLASHPOINT_GATEWAY_PORT', '8080'))
SPARK_BOOT_TIMEOUT_S = 180
GATEWAY_BOOT_TIMEOUT_S = 60
SEED_TIMEOUT_S = 900
STDERR_TAIL_LEN = 2000

CUSTOMERS_N = 1_000_000
ORDERS_N = 10_000_000
JAVA_CANDIDATES = (
    '/opt/homebrew/opt/openjdk@17',
    '/opt/homebrew/opt/openjdk@21',
    '/opt/homebrew/opt/openjdk',
)
SEED_SCRIPT = f"""
from pyspark.sql import SparkSession
s = SparkSession.builder.remote('sc://127.0.0.1:{GRPC_PORT}').getOrCreate()
s.range({CUSTOMERS_N}).selectExpr(
    'CAST(id AS INT) AS customer_id',
    "CONCAT('user_', id) AS name",
    "CASE WHEN id % 5 = 0 THEN 'north' WHEN id % 5 = 1 THEN 'south' "
    "WHEN id % 5 = 2 THEN 'east' WHEN id % 5 = 3 THEN 'west' ELSE 'central' END AS region",
    'CAST(id % 3 AS INT) AS tier',
).write.mode('overwrite').parquet('{DATA_DIR}/customers')
s.range({ORDERS_N}).selectExpr(
    'id',
    'CAST(id % {CUSTOMERS_N} AS INT) AS customer_id',
    'CAST(id % 5000 AS INT) AS product_id',
    'CAST(id AS DECIMAL(10,2)) AS amount',
    "CAST(date_add(CAST('2024-01-01' AS DATE), CAST(id % 365 AS INT)) AS STRING) AS order_date",
).write.mode('overwrite').parquet('{DATA_DIR}/orders')
print('seeded')
"""


def ensure_venv() -> None:
    if os.path.exists(VENV_PY):
        ok(f'venv present at {VENV_PY}')
        return
    say('prerequisites', 'creating gateway venv via uv')
    if subprocess.run(['uv', 'sync', '--directory', GATEWAY], check=False).returncode != 0:
        die('`uv sync --directory gateway` failed (see quickstart step 2)')


def _native_lib_path() -> str:
    rel = os.path.join(ROOT, 'driver', 'native-engine', 'build', 'release')
    for fname in ('libflashpoint_native.dylib', 'libflashpoint_native.so'):
        cand = os.path.join(rel, fname)
        if os.path.exists(cand):
            return cand
    return ''


def _spark_env() -> dict[str, str]:
    env = dict(os.environ)
    java_home = next(
        (c for c in JAVA_CANDIDATES if os.path.exists(os.path.join(c, 'bin', 'java'))),
        '',
    )
    if java_home:
        env['JAVA_HOME'] = java_home
        env['PATH'] = f'{java_home}/bin:{read_env("PATH", "")}'
    native_lib = _native_lib_path()
    if native_lib:
        env['FLASHPOINT_NATIVE_LIB'] = native_lib
    return env


EXTENSION_ARGS = (
    '--conf', 'spark.sql.extensions=io.flashpoint.FlashpointPlanExtensions',
    '--conf', 'spark.plugins=io.flashpoint.FlashpointNvmePlugin',
    '--conf', 'spark.shuffle.sort.io.plugin.class=io.flashpoint.FlashpointShuffleDataIO',
    '--conf', 'spark.locality.wait=200ms',
    '--conf', 'spark.flashpoint.autoTelemetry=true',
    '--conf', 'spark.flashpoint.rangeEquiJoin=true',
    '--conf', 'spark.flashpoint.eagerRangeAgg=true',
    '--conf', 'spark.flashpoint.rangePrefixAgg=true',
    '--conf', 'spark.flashpoint.directAggPushdown=true',
)


def _extension_args() -> list[str]:
    ext_jar = os.path.join(ROOT, 'driver', 'ext', 'target', 'flashpoint-plan-ext-0.1.0.jar')
    if not os.path.exists(ext_jar):
        return []
    args = ['--jars', ext_jar, *EXTENSION_ARGS]
    native_lib = _native_lib_path()
    if native_lib:
        lib_dir = os.path.dirname(native_lib)
        args.extend(['--conf', f'spark.driver.extraJavaOptions=-Djava.library.path={lib_dir} -Dflashpoint.native.lib={native_lib}'])
    return args


def _spark_cmd() -> list[str]:
    spark_home = subprocess.check_output(
        [VENV_PY, '-c', 'import pyspark, os; print(os.path.dirname(pyspark.__file__))'],
        text=True,
    ).strip()
    ext_args = _extension_args()
    return [
        os.path.join(spark_home, 'bin', 'spark-class'),
        'org.apache.spark.deploy.SparkSubmit',
        '--master', 'local[*]',
        '--conf', f'spark.ui.port={SPARK_UI_PORT}',
        *ext_args,
        '--class', 'org.apache.spark.sql.connect.service.SparkConnectServer',
        'spark-internal',
    ]


def boot_spark_connect(children: list[subprocess.Popen]) -> None:
    say('step 1/5', 'booting local Spark Connect server')
    if port_open('127.0.0.1', GRPC_PORT):
        warn(f'port {GRPC_PORT} already in use — reusing the running server.')
        return
    with open(os.path.join(LOG_DIR, 'spark-connect.log'), 'ab') as log:
        proc = subprocess.Popen(
            _spark_cmd(), stdout=log, stderr=subprocess.STDOUT, start_new_session=True, env=_spark_env()
        )
    children.append(proc)
    wait_port(GRPC_PORT, SPARK_BOOT_TIMEOUT_S)
    ok(f'Spark Connect listening on :{GRPC_PORT} (log: {LOG_DIR}/spark-connect.log)')


def seed_data(mode: str) -> None:
    has_data = os.path.exists(os.path.join(DATA_DIR, 'customers')) and os.path.exists(
        os.path.join(DATA_DIR, 'orders')
    )
    if mode == 'normal' and has_data:
        ok(f'demo data already present at {DATA_DIR} (pass --reseed to regenerate)')
        return
    if mode == 'skip':
        die(f'--skip-seed but no data at {DATA_DIR}')
    say('step 2/5', f'seeding {CUSTOMERS_N:,} customers × {ORDERS_N:,} orders → {DATA_DIR}')
    res = subprocess.run(
        [VENV_PY, '-c', SEED_SCRIPT], capture_output=True, text=True, timeout=SEED_TIMEOUT_S
    )
    if 'seeded' not in res.stdout:
        die(f'seeding failed:\n{res.stderr[-STDERR_TAIL_LEN:]}')
    ok(f'{CUSTOMERS_N:,} customers + {ORDERS_N:,} orders written as parquet')


def boot_gateway(children: list[subprocess.Popen]) -> None:
    say('step 3/5', 'booting gateway (local mode, AWS mocked)')
    if port_open('127.0.0.1', GATEWAY_PORT):
        warn(f'gateway already running on :{GATEWAY_PORT} — reusing it')
        return
    with open(os.path.join(LOG_DIR, 'gateway.log'), 'ab') as log:
        proc = subprocess.Popen(
            [VENV_PY, 'local_dev.py'],
            cwd=GATEWAY,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    children.append(proc)
    wait_port(GATEWAY_PORT, GATEWAY_BOOT_TIMEOUT_S)
    http_json('GET', f'http://127.0.0.1:{GATEWAY_PORT}/healthz')
    ok(f'gateway healthy on http://localhost:{GATEWAY_PORT}')


def setup_demo_warehouse(base: str) -> None:
    say('step 4/5', 'creating warehouse "demo" (size S)')
    existing = [w['name'] for w in http_json('GET', f'{base}/warehouses')['warehouses']]
    if 'demo' in existing:
        http_json('DELETE', f'{base}/warehouses/demo')
        ok('removed stale "demo" warehouse from a previous run')
    http_json('POST', f'{base}/warehouses', json.dumps({'name': 'demo', 'size': 'S'}).encode())
    ok('warehouse demo running (mapped to the local Spark Connect server)')
    say('step 4b/5', 'registering parquet data as views (through the gateway session)')
    for view in ('customers', 'orders'):
        sql = f"CREATE OR REPLACE TEMPORARY VIEW {view} USING parquet OPTIONS (path '{DATA_DIR}/{view}')"
        http_json('POST', f'{base}/warehouses/demo/query', json.dumps({'sql': sql}).encode())
    ok("temporary views customers + orders live in the gateway's session")
