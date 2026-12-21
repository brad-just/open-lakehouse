"""Platform smoke DAG, delivered by git-sync like every DAG in dags/.

Runs on the KubernetesExecutor (each task is its own pod) and exercises in-cluster connectivity from Airflow to
Trino and Nessie.
"""

from datetime import datetime
from typing import Any

import requests
from airflow.sdk import dag, task

TRINO = "http://trino.trino.svc.cluster.local:8080"
NESSIE = "http://nessie.nessie.svc.cluster.local:19120"


def _get(url: str) -> dict[str, Any]:
    """GET a JSON document, raising on HTTP errors."""
    r = requests.get(url, timeout=30)
    r.raise_for_status()
    body: dict[str, Any] = r.json()
    return body


@dag(dag_id="lakehouse_smoke", schedule=None, start_date=datetime(2024, 1, 1), catchup=False, tags=["smoke"])
def lakehouse_smoke() -> None:
    """Check that Trino and Nessie answer from inside the cluster."""

    @task
    def trino_info() -> str:
        """Return Trino's version, failing if the coordinator is still starting."""
        info = _get(f"{TRINO}/v1/info")
        assert info.get("starting") is False, info
        return str(info["nodeVersion"]["version"])

    @task
    def nessie_config() -> str | None:
        """Return Nessie's default branch."""
        branch = _get(f"{NESSIE}/api/v2/config").get("defaultBranch")
        return None if branch is None else str(branch)

    @task
    def report(trino_version: str, branch: str | None) -> None:
        """Print what was found."""
        print(f"trino={trino_version} nessie default branch={branch}")

    report(trino_info(), nessie_config())


lakehouse_smoke()
