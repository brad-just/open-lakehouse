# Flink job image: Flink + the Iceberg and Kafka jars + PyFlink + the job runner. Stream definitions come from the
# stream-jobs chart, so a new stream needs no new image.
# Build from the repo root (`make stream-up` does). Jar versions move together (docs/streaming.md, rule S12).
FROM flink:2.3.1-java17
USER root
ARG MAVEN=https://repo1.maven.org/maven2
RUN set -eux; cd /opt/flink/lib; \
    for p in org/apache/iceberg/iceberg-flink-runtime-2.3/1.12.0/iceberg-flink-runtime-2.3-1.12.0.jar \
             org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar \
             org/apache/flink/flink-sql-connector-kafka/5.1.0-2.3/flink-sql-connector-kafka-5.1.0-2.3.jar \
             org/apache/hadoop/hadoop-client-api/3.3.4/hadoop-client-api-3.3.4.jar \
             org/apache/hadoop/hadoop-client-runtime/3.3.4/hadoop-client-runtime-3.3.4.jar \
             commons-logging/commons-logging/1.2/commons-logging-1.2.jar; do curl -fSLO "${MAVEN}/${p}"; done; \
    mkdir -p /opt/flink/plugins/s3-fs-hadoop; cp /opt/flink/opt/flink-s3-fs-hadoop-*.jar /opt/flink/plugins/s3-fs-hadoop/
COPY --from=ghcr.io/astral-sh/uv:0.10.10 /uv /usr/local/bin/uv
WORKDIR /opt/job
COPY docker/flink/pyproject.toml docker/flink/uv.lock ./
ENV UV_PYTHON_INSTALL_DIR=/opt/python UV_PROJECT_ENVIRONMENT=/opt/venv UV_LINK_MODE=copy
RUN uv sync --frozen --no-install-project
COPY src/lakehouse /opt/job/lakehouse
ENV PYTHONPATH=/opt/job
USER flink
