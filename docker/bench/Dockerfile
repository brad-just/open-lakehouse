# Trino benchmark runner image. Build from the repo root: docker build -f docker/bench/Dockerfile .
# The runner is the `lakehouse` package (extra `bench`), installed with uv from the pinned lockfile.
FROM python:3.12-slim AS queries
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates && rm -rf /var/lib/apt/lists/*
COPY bench/fetch-queries.sh /fetch-queries.sh
RUN /fetch-queries.sh /opt/queries

FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.10.10 /uv /usr/local/bin/uv
WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
COPY src/ src/
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy
RUN uv sync --frozen --no-dev --extra bench
COPY bench/suites/ /opt/suites/
COPY --from=queries /opt/queries /opt/queries
RUN useradd -u 10001 bench
USER 10001
ENV PATH=/app/.venv/bin:$PATH
ENTRYPOINT ["lakehouse-bench"]
