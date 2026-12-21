"""Endpoints and credentials for the services the DAG code itself talks to (Airbyte). dbt reads its own Trino settings
from dbt/profiles.yml.

Everything is read from environment variables so a profile can change endpoints and add authentication WITHOUT touching
DAG code. Credentials are optional: with none set, requests are sent unauthenticated (the local profile).

    AIRBYTE_URL            default http://airbyte-airbyte-server-svc.airbyte.svc.cluster.local:8001
    AIRBYTE_API_TOKEN      bearer token, or
    AIRBYTE_CLIENT_ID / AIRBYTE_CLIENT_SECRET   application credentials (exchanged for a token)

Inject them with a Kubernetes Secret named `lakehouse-pipeline-auth` in the airflow namespace (optional; see
docs/authentication.md); the Airflow release loads it via extraEnvFrom when present.
"""

import os

AIRBYTE_URL = os.environ.get("AIRBYTE_URL", "http://airbyte-airbyte-server-svc.airbyte.svc.cluster.local:8001").rstrip(
    "/"
)
