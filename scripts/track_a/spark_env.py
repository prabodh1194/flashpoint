"""Local Spark Connect lifecycle and session configuration for Track A."""

import os
import subprocess
from typing import Any

from demo_steps import LOG_DIR as DEMO_LOG_DIR
from demo_steps import boot_spark_connect
from pyspark.sql import SparkSession
from track_a.config import GRPC_PORT, LOG_DIR, SHUFFLE_PARTITIONS


def start_local_spark(children: list[subprocess.Popen]) -> None:
    """Reuse or boot the local Spark Connect server via shared demo_steps."""
    os.makedirs(LOG_DIR, exist_ok=True)
    os.makedirs(DEMO_LOG_DIR, exist_ok=True)
    boot_spark_connect(children)


def connect_session(remote_url: str = f'sc://127.0.0.1:{GRPC_PORT}') -> Any:
    """Create a Spark Connect client (local or GCP GCE driver) configured for skew telemetry."""
    spark = SparkSession.builder.remote(remote_url).getOrCreate()
    spark.conf.set('spark.sql.shuffle.partitions', str(SHUFFLE_PARTITIONS))
    spark.conf.set('spark.sql.adaptive.enabled', 'true')
    return spark
