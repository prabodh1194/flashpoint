FROM maven:3.9-eclipse-temurin-17 AS ext-builder
WORKDIR /ext
COPY ext/pom.xml .
COPY ext/src ./src
RUN mvn -q package

FROM rust:1.85-bookworm AS native-builder
WORKDIR /native
COPY native-engine/Cargo.toml native-engine/Cargo.lock ./
COPY native-engine/.cargo ./.cargo
COPY native-engine/src ./src
RUN cargo build --release --lib

FROM eclipse-temurin:17-jre-jammy

ARG SPARK_VERSION=4.0.2
ARG HADOOP_VERSION=3
ARG ICEBERG_VERSION=1.10.0
ARG COMET_VERSION=1.2.0

ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${PATH}"
ENV SPARK_VERSION=${SPARK_VERSION}
ENV FLASHPOINT_NATIVE_LIB=/opt/flashpoint/lib/libflashpoint_native.so
ENV LD_LIBRARY_PATH="/opt/flashpoint/lib:${LD_LIBRARY_PATH}"

# Install Spark + Iceberg Spark 4.0 runtime + AWS S3/Glue bundle + DataFusion Comet 1.2.0
RUN apt-get update && apt-get install -y --no-install-recommends curl procps iproute2 coreutils jq && \
    curl -fsSL "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz" \
      | tar -xz -C /opt && \
    mv "/opt/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}" "${SPARK_HOME}" && \
    curl -fsSL "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.0_2.13-${ICEBERG_VERSION}.jar" \
      -o "${SPARK_HOME}/jars/iceberg-spark-runtime-4.0_2.13-${ICEBERG_VERSION}.jar" && \
    curl -fsSL "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" \
      -o "${SPARK_HOME}/jars/iceberg-aws-bundle-${ICEBERG_VERSION}.jar" && \
    curl -fsSL "https://repo1.maven.org/maven2/org/apache/datafusion/comet-spark-spark4.0_2.13/${COMET_VERSION}/comet-spark-spark4.0_2.13-${COMET_VERSION}.jar" \
      -o "${SPARK_HOME}/jars/comet-spark-spark4.0_2.13-${COMET_VERSION}.jar" && \
    mkdir -p /opt/flashpoint/lib && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

COPY --from=ext-builder /ext/target/flashpoint-plan-ext-0.1.0.jar "${SPARK_HOME}/jars/"
COPY --from=native-builder /native/build/release/libflashpoint_native.so /opt/flashpoint/lib/libflashpoint_native.so

# Pre-register a fixed hostname and build AppCDS class archive for Tier B warm JVM boot (#6).
RUN echo "127.0.0.1 spark-driver" >> /etc/hosts && \
    java -Xshare:dump -XX:SharedArchiveFile="${SPARK_HOME}/conf/appcds.jsa" -version >/dev/null 2>&1 || true
ENV HOSTNAME=spark-driver

COPY entrypoint.sh /opt/entrypoint.sh
RUN chmod +x /opt/entrypoint.sh

# gRPC | master RPC | master UI | driver RPC | block manager | driver UI (SQL REST API)
EXPOSE 15002 7077 8080 7078 7337 4040

ENTRYPOINT ["/opt/entrypoint.sh"]
