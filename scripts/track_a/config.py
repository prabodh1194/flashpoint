"""Configuration and thresholds for the Track A real Hugging Face prototype."""

import os

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
GATEWAY_PY = os.path.join(ROOT_DIR, 'gateway', '.venv', 'bin', 'python')
WORK_DIR = '/tmp/flashpoint-track-a'
HF_DIR = f'{WORK_DIR}/hf'
LOG_DIR = f'{WORK_DIR}/logs'
REGISTRY_PATH = f'{WORK_DIR}/plan_registry.json'
TELEMETRY_PATH = f'{WORK_DIR}/telemetry_runs.json'

FHVHV_MAR_URL = 'https://huggingface.co/datasets/DinoPonjevic/NYC_TaxiData_RAW/resolve/main/2020/fhvhv/fhvhv_tripdata_2020-03.parquet'
YELLOW_FEB_URL = 'https://huggingface.co/datasets/DinoPonjevic/NYC_TaxiData_RAW/resolve/main/2020/yellow/yellow_tripdata_2020-02.parquet'
YELLOW_MAR_URL = 'https://huggingface.co/datasets/DinoPonjevic/NYC_TaxiData_RAW/resolve/main/2020/yellow/yellow_tripdata_2020-03.parquet'

FHVHV_MAR_RAW = f'{HF_DIR}/fhvhv_tripdata_2020-03.parquet'
YELLOW_FEB_RAW = f'{HF_DIR}/yellow_tripdata_2020-02.parquet'
YELLOW_MAR_RAW = f'{HF_DIR}/yellow_tripdata_2020-03.parquet'
FHVHV_MAR_PART = f'{HF_DIR}/fhvhv_mar_part'
FEB_CORR_PATH = f'{HF_DIR}/feb_ref_parquet'

GRPC_PORT = 15002
SPARK_UI_HOST = '127.0.0.1'
SPARK_UI_PORT = 4040
BOOT_TIMEOUT_S = 180
HTTP_TIMEOUT_S = 5.0
POLL_INTERVAL_S = 0.2

SHUFFLE_PARTITIONS = 32
WINDOW_DAYS = 5

TRAIN_DAYS = (5, 6, 7, 8, 9, 10)
BENCH_DAYS = (11, 12, 13, 14)
DRIFT_CHECK_DAYS = (15, 20, 25, 30)

MIN_VOLUME_RETENTION = 0.70
MIN_ZONE_JACCARD = 0.65
MAX_BROADCAST_DIM_ROWS = 900_000
MAX_ROLLBACK_SPILL_BYTES = 5_000_000
MAX_ROLLBACK_SKEW_RATIO = 5.0
MAX_ROLLBACK_LATENCY_MULT = 1.5
