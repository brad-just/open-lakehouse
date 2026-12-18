# Custom Spark image: Iceberg + Nessie + object-store connectors for ALL storage backends (S3, ADLS, GCS-ready).
# Build from repo root: docker build -f docker/spark/Dockerfile .   (target `bench` adds the benchmark runner)
FROM apache/spark:3.5.3 AS base
USER root
# Version alignment: iceberg-spark-runtime must match Spark 3.5 / Scala 2.12; hadoop-* must match Hadoop bundled in the base image.
ARG ICEBERG_VERSION=1.7.1
ARG NESSIE_VERSION=0.99.0       # TODO: align with the Nessie chart's appVersion (components/registry.yaml)
ARG HADOOP_VERSION=3.3.4
ARG AWS_SDK_BUNDLE_VERSION=1.12.262   # matches hadoop-aws 3.3.4
ARG AZURE_STORAGE_VERSION=8.6.6        # TODO: verify against hadoop-azure 3.3.4 POM
ARG SPARK_SCALA=3.5_2.12
ARG MAVEN=https://repo1.maven.org/maven2
RUN set -eux; cd "${SPARK_HOME}/jars"; \
    curl -fSLO "${MAVEN}/org/apache/iceberg/iceberg-spark-runtime-${SPARK_SCALA}/${ICEBERG_VERSION}/iceberg-spark-runtime-${SPARK_SCALA}-${ICEBERG_VERSION}.jar"; \
    curl -fSLO "${MAVEN}/org/projectnessie/nessie-integrations/nessie-spark-extensions-${SPARK_SCALA}/${NESSIE_VERSION}/nessie-spark-extensions-${SPARK_SCALA}-${NESSIE_VERSION}.jar"; \
    curl -fSLO "${MAVEN}/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar"; \
    curl -fSLO "${MAVEN}/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar"; \
    curl -fSLO "${MAVEN}/org/apache/hadoop/hadoop-azure/${HADOOP_VERSION}/hadoop-azure-${HADOOP_VERSION}.jar"; \
    curl -fSLO "${MAVEN}/com/microsoft/azure/azure-storage/${AZURE_STORAGE_VERSION}/azure-storage-${AZURE_STORAGE_VERSION}.jar"
USER spark

FROM base AS bench
USER root
COPY bench/runner/spark_runner.py /opt/bench/spark_runner.py
COPY bench/suites/ /opt/suites/
USER spark
# queries are fetched at build time: docker build --target bench with BuildKit context or mount from `bench/fetch-queries.sh /opt/queries`

FROM base AS final
