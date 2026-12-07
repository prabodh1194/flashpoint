#!/usr/bin/env bash
set -euo pipefail

SPARK_ROLE="${SPARK_ROLE:-driver}"

METADATA_URI="${ECS_CONTAINER_METADATA_URI_V4:-}"
if [ -n "$METADATA_URI" ]; then
  IP=$(curl -s "${METADATA_URI}/task" \
    | jq -r '.Containers[0].Networks[0].IPv4Addresses[0]')
else
  IP="127.0.0.1"
fi

if [ "$SPARK_ROLE" = "executor" ]; then
  echo "Starting executor — IP=${IP}, master=${SPARK_MASTER_URL}"

  exec "${SPARK_HOME}/bin/spark-class" org.apache.spark.deploy.worker.Worker \
    --cores "${SPARK_EXECUTOR_CORES:-2}" \
    --memory "${SPARK_EXECUTOR_MEMORY:-6g}" \
    --host "${IP}" \
    "${SPARK_MASTER_URL:?SPARK_MASTER_URL required for executor}"
fi

# --- Driver path ---

MASTER_URL="spark://${IP}:7077"
echo "Driver IP: ${IP}, master: ${MASTER_URL}"

"${SPARK_HOME}/bin/spark-class" org.apache.spark.deploy.master.Master \
  --host "${IP}" \
  --port 7077 \
  --webui-port 8080 &
MASTER_PID=$!

until curl -sf "http://${IP}:8080/json/" >/dev/null 2>&1; do
  sleep 1
done
echo "Master ready at ${MASTER_URL}"

APPCDS_OPT=""
if [ -f "${SPARK_HOME}/conf/appcds.jsa" ]; then
  APPCDS_OPT="-XX:SharedArchiveFile=${SPARK_HOME}/conf/appcds.jsa"
fi

EXTENSIONS="io.flashpoint.FlashpointPlanExtensions"
ICEBERG_ARGS=()
if [ -n "${FLASHPOINT_WAREHOUSE_S3:-}" ]; then
  EXTENSIONS="${EXTENSIONS},org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
  CATALOG_IMPL="${FLASHPOINT_ICEBERG_CATALOG_IMPL:-org.apache.iceberg.aws.glue.GlueCatalog}"
  IO_IMPL="${FLASHPOINT_ICEBERG_IO_IMPL:-org.apache.iceberg.aws.s3.S3FileIO}"
  ICEBERG_ARGS+=(
    --conf spark.sql.catalog.iceberg=org.apache.iceberg.spark.SparkCatalog
    --conf spark.sql.catalog.iceberg.warehouse="${FLASHPOINT_WAREHOUSE_S3}"
    --conf spark.sql.catalog.iceberg.catalog-impl="${CATALOG_IMPL}"
    --conf spark.sql.catalog.iceberg.io-impl="${IO_IMPL}"
  )
fi

exec "${SPARK_HOME}/bin/spark-submit" \
  --class org.apache.spark.sql.connect.service.SparkConnectServer \
  --master "${MASTER_URL}" \
  --conf spark.connect.grpc.binding.port=15002 \
  --conf spark.connect.grpc.arrow.maxBatchSize=134217728 \
  --conf spark.driver.host="${IP}" \
  --conf spark.driver.port=7078 \
  --conf spark.blockManager.port=7337 \
  --conf spark.driver.memory="${SPARK_DRIVER_MEMORY:-4g}" \
  --conf spark.executor.memory="${SPARK_EXECUTOR_MEMORY:-6g}" \
  --conf spark.executor.cores="${SPARK_EXECUTOR_CORES:-2}" \
  --conf spark.local.dir="${FLASHPOINT_SHUFFLE_DIR:-/tmp/flashpoint-shuffle}" \
  --conf spark.locality.wait=200ms \
  --conf spark.dynamicAllocation.enabled=false \
  --conf spark.plugins=io.flashpoint.FlashpointNvmePlugin \
  --conf spark.shuffle.sort.io.plugin.class=io.flashpoint.FlashpointShuffleDataIO \
  --conf spark.shuffle.spill.compress=true \
  --conf spark.shuffle.compress=true \
  --conf spark.io.compression.codec=lz4 \
  --conf spark.sql.extensions="${EXTENSIONS}" \
  --conf spark.driver.extraJavaOptions="${APPCDS_OPT:-}" \
  --conf spark.flashpoint.autoTelemetry=true \
  --conf spark.ui.enabled=true \
  --conf spark.ui.port=4040 \
  "${ICEBERG_ARGS[@]}" \
  "${SPARK_HOME}/jars/spark-connect_*.jar"
