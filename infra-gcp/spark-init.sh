#!/bin/bash
set -euo pipefail

SPARK_VERSION="4.0.2"
COMET_VERSION="1.2.0"
SPARK_DIR="/opt/spark"
ROLE="${role}"
MASTER_HOST="${master_host}"
BUCKET="${bucket}"

export DEBIAN_FRONTEND=noninteractive
apt-get update -y
apt-get install -y openjdk-17-jdk-headless curl ca-certificates python3 python3-pip

if [ ! -d "$SPARK_DIR" ]; then
  curl -fsSL "https://archive.apache.org/dist/spark/spark-$${SPARK_VERSION}/spark-$${SPARK_VERSION}-bin-hadoop3.tgz" -o /tmp/spark.tgz
  mkdir -p "$SPARK_DIR"
  tar -xzf /tmp/spark.tgz -C "$SPARK_DIR" --strip-components=1
  rm -f /tmp/spark.tgz
fi

# Bundled DataFusion Comet (x86_64 libcomet.so) + Spark Connect + GCS connector on static classpath.
COMET_JAR="$SPARK_DIR/jars/comet-spark-spark4.0_2.13-$${COMET_VERSION}.jar"
if [ ! -f "$COMET_JAR" ]; then
  curl -fsSL "https://repo1.maven.org/maven2/org/apache/datafusion/comet-spark-spark4.0_2.13/$${COMET_VERSION}/comet-spark-spark4.0_2.13-$${COMET_VERSION}.jar" -o "$COMET_JAR"
fi

GCS_JAR="$SPARK_DIR/jars/gcs-connector-hadoop3-latest.jar"
if [ ! -f "$GCS_JAR" ]; then
  curl -fsSL "https://storage.googleapis.com/hadoop-lib/gcs/gcs-connector-hadoop3-latest.jar" -o "$GCS_JAR"
fi

# Download optional Flashpoint SparkPlan extensions JAR if published to the workspace bucket
EXT_JAR="$SPARK_DIR/jars/flashpoint-plan-ext-0.1.0.jar"
gsutil cp "gs://$${BUCKET}/jars/flashpoint-plan-ext-0.1.0.jar" "$EXT_JAR" 2>/dev/null || true

# Mount attached GCP Local SSD NVMe drive(s) onto /mnt/nvme, preserving separate cache/ and shuffle/ headroom.
NVME_DEVS=(/dev/disk/by-id/google-local-nvme-ssd*)
if [ -b "$${NVME_DEVS[0]:-}" ]; then
  if ! mountpoint -q /mnt/nvme; then
    mkdir -p /mnt/nvme
    if [ "$${#NVME_DEVS[@]}" -gt 1 ]; then
      apt-get install -y mdadm
      mdadm --create /dev/md0 --level=0 --raid-devices="$${#NVME_DEVS[@]}" --chunk=256 "$${NVME_DEVS[@]}"
      NVME_BLK="/dev/md0"
    else
      NVME_BLK="$${NVME_DEVS[0]}"
    fi
    mkfs.ext4 -F -m 0 -E lazy_itable_init=0,lazy_journal_init=0,discard "$NVME_BLK"
    mount -o noatime,discard,defaults,nofail "$NVME_BLK" /mnt/nvme
  fi
  NVME_CACHE_DIR="/mnt/nvme/cache"
  NVME_SHUFFLE_DIR="/mnt/nvme/shuffle"
  NVME_CACHE_MAX_BYTES="193273528320"
else
  NVME_CACHE_DIR="/dev/shm/flashpoint-gcs-cache"
  NVME_SHUFFLE_DIR="/var/tmp/flashpoint-shuffle"
  NVME_CACHE_MAX_BYTES="8589934592"
fi
mkdir -p "$NVME_CACHE_DIR" "$NVME_SHUFFLE_DIR"
chmod 1777 "$NVME_CACHE_DIR" "$NVME_SHUFFLE_DIR"

GS_IMPL="com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem"
PLUGINS="org.apache.spark.CometPlugin"
EXT_CONF=""
if [ -f "$EXT_JAR" ]; then
  GS_IMPL="io.flashpoint.FlashpointCachedGcsFS"
  PLUGINS="org.apache.spark.CometPlugin,io.flashpoint.FlashpointNvmePlugin"
  EXT_CONF="--conf spark.sql.extensions=io.flashpoint.FlashpointPlanExtensions --conf spark.shuffle.sort.io.plugin.class=io.flashpoint.FlashpointShuffleDataIO"
fi

LOCAL_IP=$(curl -fsSL -H "Metadata-Flavor: Google" http://metadata.google.internal/computeMetadata/v1/instance/network-interfaces/0/ip)

cat > "$SPARK_DIR/conf/spark-defaults.conf" <<EOF
spark.local.dir                                   $${NVME_SHUFFLE_DIR}
spark.locality.wait                               200ms
spark.hadoop.fs.gs.impl                           $${GS_IMPL}
spark.hadoop.fs.flashpoint.cache.delegate         com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem
spark.hadoop.fs.flashpoint.cache.enabled          true
spark.hadoop.fs.flashpoint.cache.dir              $${NVME_CACHE_DIR}
spark.hadoop.fs.flashpoint.cache.maxBytes         $${NVME_CACHE_MAX_BYTES}
spark.hadoop.fs.AbstractFileSystem.gs.impl        com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS
spark.hadoop.fs.gs.auth.type                      APPLICATION_DEFAULT
spark.hadoop.fs.gs.inputstream.fadvise            RANDOM
spark.sql.parquet.filterPushdown                  true
spark.sql.parquet.recordLevelFilter.enabled       true
spark.sql.shuffle.partitions                      72
spark.sql.adaptive.coalescePartitions.parallelismFirst false
spark.sql.adaptive.advisoryPartitionSizeInBytes   32m
spark.sql.adaptive.coalescePartitions.minPartitionNum 24
spark.comet.maxTempDirectorySize                  150g
spark.comet.shuffle.native.writeBufferSize        8388608
spark.comet.exec.memoryPool                       greedy_unified
spark.comet.batchSize                             16384
spark.comet.parquet.read.io.mergeRanges.delta     131072
spark.comet.parquet.read.parallel.io.enabled      true
spark.comet.parquet.respectFilterPushdown         false
spark.comet.scan.unsignedSmallIntSafetyCheck    false
spark.comet.convert.csv.enabled                   true
spark.comet.convert.broadcastBuildSide.enabled    true
spark.comet.shuffle.enabled                       true
spark.comet.shuffle.mode                          auto
spark.comet.exec.aggregate.skipPartial.enabled    false
spark.comet.shuffle.compression.codec             lz4
spark.sql.autoBroadcastJoinThreshold              536870912
spark.sql.adaptive.autoBroadcastJoinThreshold     536870912
spark.flashpoint.nvmeDir                          $${NVME_CACHE_DIR}
spark.flashpoint.shuffle.durableUri               gs://$${BUCKET}/shuffle-durable
spark.flashpoint.shuffle.asyncFlushMinBytes       16777216
spark.flashpoint.shuffle.reliable.enabled         true
spark.hadoop.fs.s3a.endpoint                      http://127.0.0.1:18080
spark.hadoop.fs.s3a.path.style.access             true
spark.hadoop.fs.s3a.connection.ssl.enabled        false
spark.hadoop.fs.s3a.aws.credentials.provider      org.apache.hadoop.fs.s3a.AnonymousAWSCredentialsProvider
spark.sql.warehouse.dir                           gs://$${BUCKET}/warehouse
spark.driver.memory                               ${driver_mem}
spark.executor.memory                             5g
spark.executor.memoryOverhead                     6g
spark.memory.offHeap.enabled                      true
spark.memory.offHeap.size                         16g
EOF

cat > "$SPARK_DIR/conf/spark-env.sh" <<EOF
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export SPARK_LOCAL_IP=$${LOCAL_IP}
export SPARK_LOCAL_DIRS=$${NVME_SHUFFLE_DIR}
EOF
chmod +x "$SPARK_DIR/conf/spark-env.sh"

# Start local NVMe HTTP range-caching proxy for both Comet object_store and HTTP Parquet scans.
if [ -f "$EXT_JAR" ]; then
  mkdir -p "$${NVME_CACHE_DIR}/http-range"
  cat > /etc/systemd/system/flashpoint-nvme-proxy.service <<UNIT
[Unit]
Description=Flashpoint Local NVMe HTTP Range-Caching Proxy
After=network-online.target

[Service]
Type=simple
ExecStart=/usr/bin/java -Xmx256m -cp "$EXT_JAR:$SPARK_DIR/jars/*" io.flashpoint.FlashpointNvmeRangeProxy 18080 $${NVME_CACHE_DIR}/http-range $${NVME_CACHE_MAX_BYTES}
Restart=on-failure
RestartSec=2

[Install]
WantedBy=multi-user.target
UNIT
  systemctl daemon-reload
  systemctl enable flashpoint-nvme-proxy
  systemctl start flashpoint-nvme-proxy
fi

if [ "$ROLE" = "driver" ]; then
  cat > /etc/systemd/system/flashpoint-spark-master.service <<UNIT
[Unit]
Description=Spark Standalone Master
After=network-online.target
Wants=network-online.target

[Service]
Type=forking
Environment=SPARK_HOME=$SPARK_DIR
ExecStart=$SPARK_DIR/sbin/start-master.sh --host $LOCAL_IP --port 7077 --webui-port 8080
ExecStop=$SPARK_DIR/sbin/stop-master.sh
Restart=on-failure

[Install]
WantedBy=multi-user.target
UNIT

  CONNECT_JAR=$(ls "$SPARK_DIR"/jars/spark-connect_*.jar 2>/dev/null | head -n1 || true)
  if [ -n "$CONNECT_JAR" ]; then
    CONNECT_CMD="$SPARK_DIR/bin/spark-submit --master spark://$LOCAL_IP:7077 --class org.apache.spark.sql.connect.service.SparkConnectServer"
    CONNECT_PKG="$CONNECT_JAR"
  else
    CONNECT_CMD="$SPARK_DIR/bin/spark-submit --master spark://$LOCAL_IP:7077 --class org.apache.spark.sql.connect.service.SparkConnectServer --packages org.apache.spark:spark-connect_2.13:$${SPARK_VERSION}"
    CONNECT_PKG=""
  fi

  cat > /etc/systemd/system/flashpoint-spark-connect.service <<UNIT
[Unit]
Description=Spark Connect Server (Spark 4.0.2 + Comet 1.2.0)
After=flashpoint-spark-master.service
Requires=flashpoint-spark-master.service

[Service]
Type=simple
Environment=HOME=/root
Environment=SPARK_HOME=$SPARK_DIR
ExecStart=$CONNECT_CMD --conf spark.connect.grpc.binding.port=15002 --conf spark.ui.port=4040 --conf spark.executor.memory=5g --conf spark.plugins=$PLUGINS --conf spark.shuffle.manager=org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager --conf spark.comet.enabled=true --conf spark.comet.exec.enabled=true --conf spark.comet.scan.enabled=true --conf spark.comet.scan.impl=native_iceberg_compat --conf spark.comet.exec.shuffle.enabled=true --conf spark.comet.exec.shuffle.mode=auto --conf spark.comet.cast.allowIncompatible=true --conf spark.comet.expression.Hour.allowIncompatible=true --conf spark.comet.explainFallback.enabled=true $EXT_CONF $CONNECT_PKG
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
UNIT

  systemctl daemon-reload
  systemctl enable flashpoint-spark-master flashpoint-spark-connect
  systemctl start flashpoint-spark-master
  sleep 3
  systemctl start flashpoint-spark-connect
else
  cat > /etc/systemd/system/flashpoint-spark-worker.service <<UNIT
[Unit]
Description=Spark Standalone Worker
After=network-online.target
Wants=network-online.target

[Service]
Type=forking
Environment=SPARK_HOME=$SPARK_DIR
ExecStart=$SPARK_DIR/sbin/start-worker.sh spark://$MASTER_HOST:7077
ExecStop=$SPARK_DIR/sbin/stop-worker.sh
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
UNIT

  systemctl daemon-reload
  systemctl enable flashpoint-spark-worker
  systemctl start flashpoint-spark-worker
fi
