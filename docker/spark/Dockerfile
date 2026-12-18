# Custom Spark image: Iceberg + Nessie + object-store connectors for ALL storage backends (S3, ADLS).
# Build from repo root:  docker build -f docker/spark/Dockerfile .            (default target: plain Spark image)
#                        docker build -f docker/spark/Dockerfile --target bench .   (adds the benchmark runner + queries)
FROM apache/spark:3.5.3-python3 AS base
USER root
# Version alignment: iceberg-spark-runtime must match Spark 3.5 / Scala 2.12; hadoop-* must match Hadoop bundled in the base image.
ARG ICEBERG_VERSION=1.7.1
# TODO: align NESSIE_VERSION with the Nessie chart's appVersion (components/registry.yaml)
ARG NESSIE_VERSION=0.99.0
ARG HADOOP_VERSION=3.3.4
# AWS SDK bundle matches hadoop-aws 3.3.4
ARG AWS_SDK_BUNDLE_VERSION=1.12.262
# TODO: verify AZURE_STORAGE_VERSION against the hadoop-azure 3.3.4 POM
ARG AZURE_STORAGE_VERSION=8.6.6
ARG SPARK_SCALA=3.5_2.12
ARG MAVEN=https://repo1.maven.org/maven2
RUN set -eux; cd "${SPARK_HOME}/jars"; \
    curl -fSLO "${MAVEN}/org/apache/iceberg/iceberg-spark-runtime-${SPARK_SCALA}/${ICEBERG_VERSION}/iceberg-spark-runtime-${SPARK_SCALA}-${ICEBERG_VERSION}.jar"; \
    curl -fSLO "${MAVEN}/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar"; \
    curl -fSLO "${MAVEN}/org/projectnessie/nessie-integrations/nessie-spark-extensions-${SPARK_SCALA}/${NESSIE_VERSION}/nessie-spark-extensions-${SPARK_SCALA}-${NESSIE_VERSION}.jar"; \
    curl -fSLO "${MAVEN}/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar"; \
    curl -fSLO "${MAVEN}/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar"; \
    curl -fSLO "${MAVEN}/org/apache/hadoop/hadoop-azure/${HADOOP_VERSION}/hadoop-azure-${HADOOP_VERSION}.jar"; \
    curl -fSLO "${MAVEN}/com/microsoft/azure/azure-storage/${AZURE_STORAGE_VERSION}/azure-storage-${AZURE_STORAGE_VERSION}.jar"
USER spark

FROM python:3.12-slim AS queries
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates && rm -rf /var/lib/apt/lists/*
COPY bench/fetch-queries.sh /fetch-queries.sh
RUN /fetch-queries.sh /opt/queries

FROM base AS bench
COPY --chown=spark bench/runner/spark_runner.py /opt/bench/spark_runner.py
COPY --chown=spark --from=queries /opt/queries /opt/queries

FROM base AS final
