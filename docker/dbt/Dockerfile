# dbt + the Trino adapter, installed with uv from the pinned lockfile (docker/dbt/uv.lock; update with `uv lock` there).
# The project itself is NOT baked in: Airflow's dbt task clones the repo with a git-sync init container.
FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.10.10 /uv /usr/local/bin/uv
WORKDIR /opt/dbt
COPY pyproject.toml uv.lock ./
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy
RUN uv sync --frozen --no-install-project --no-dev
RUN useradd -u 10001 -m dbt
USER 10001
WORKDIR /repo
ENV PATH=/opt/dbt/.venv/bin:$PATH DBT_PROFILES_DIR=/repo/dbt DBT_PROJECT_DIR=/repo/dbt DBT_TARGET_PATH=/tmp/dbt-target DBT_LOG_PATH=/tmp/dbt-logs DBT_SEND_ANONYMOUS_USAGE_STATS=false
ENTRYPOINT ["dbt"]
