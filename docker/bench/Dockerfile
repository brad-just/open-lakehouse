# Build from repo root: docker build -f docker/bench/Dockerfile .
FROM python:3.12-slim AS queries
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates && rm -rf /var/lib/apt/lists/*
COPY bench/fetch-queries.sh /fetch-queries.sh
RUN /fetch-queries.sh /opt/queries

FROM python:3.12-slim
WORKDIR /opt/bench
COPY bench/runner/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY bench/runner/ /opt/bench/
COPY bench/suites/ /opt/suites/
COPY --from=queries /opt/queries /opt/queries
RUN useradd -u 10001 bench
USER 10001
ENTRYPOINT ["python", "/opt/bench/main.py"]
