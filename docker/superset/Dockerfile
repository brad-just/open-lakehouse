FROM apache/superset:5.0.0

# The base image ships without database drivers: add psycopg2 (metadata DB) and trino (query engine).
# ensurepip is needed first because the venv was built without pip.
USER root
RUN /app/.venv/bin/python3 -m ensurepip --upgrade --default-pip \
 && /app/.venv/bin/python3 -m pip install --quiet --no-cache-dir psycopg2-binary "trino[sqlalchemy]"
USER superset
