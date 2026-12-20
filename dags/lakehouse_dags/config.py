"""Endpoints and credentials for the services the DAGs talk to.

Everything is read from environment variables so a profile can change endpoints and add authentication WITHOUT touching
DAG code. Credentials are optional: with none set, requests are sent unauthenticated (the local profile).

    AIRBYTE_URL            default http://airbyte-airbyte-server-svc.airbyte.svc.cluster.local:8001
    AIRBYTE_API_TOKEN      bearer token, or
    AIRBYTE_CLIENT_ID / AIRBYTE_CLIENT_SECRET   application credentials (exchanged for a token)
    TRINO_URL              default http://trino.trino.svc.cluster.local:8080
    TRINO_USER             default "airflow"
    TRINO_JWT              bearer token for JWT auth, or
    TRINO_PASSWORD         with TRINO_USER, HTTP basic auth (Trino requires https for passwords)

Inject them with a Kubernetes Secret named `lakehouse-pipeline-auth` in the airflow namespace (optional; see
docs/authentication.md); the Airflow release loads it via extraEnvFrom when present.
"""
import os

AIRBYTE_URL = os.environ.get("AIRBYTE_URL", "http://airbyte-airbyte-server-svc.airbyte.svc.cluster.local:8001").rstrip("/")
TRINO_URL = os.environ.get("TRINO_URL", "http://trino.trino.svc.cluster.local:8080").rstrip("/")
TRINO_USER = os.environ.get("TRINO_USER", "airflow")
TRINO_CATALOG = os.environ.get("TRINO_CATALOG", "iceberg")
