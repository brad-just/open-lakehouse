# dbt + the Trino adapter. The project itself is NOT baked in: Airflow's dbt task clones the repo with a git-sync init container.
FROM python:3.12-slim
RUN pip install --no-cache-dir "dbt-trino==1.12.0" "dbt-core==1.12.8"
RUN useradd -u 10001 -m dbt
USER 10001
WORKDIR /repo
ENV DBT_PROFILES_DIR=/repo/dbt DBT_PROJECT_DIR=/repo/dbt DBT_TARGET_PATH=/tmp/dbt-target DBT_LOG_PATH=/tmp/dbt-logs DBT_SEND_ANONYMOUS_USAGE_STATS=false
ENTRYPOINT ["dbt"]
