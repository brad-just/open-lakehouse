"""Platform smoke DAG, delivered by git-sync like every DAG in dags/.

Runs on the KubernetesExecutor (each task is its own pod) and exercises in-cluster connectivity from Airflow to
Trino and the Polaris catalog.
"""

from datetime import datetime
from typing import Any

import requests
from airflow.sdk import dag, task

TRINO = "http://trino.trino.svc.cluster.local:8080"
POLARIS_HEALTH = "http://polaris-mgmt.polaris.svc.cluster.local:8182/q/health/ready"


def _get(url: str) -> dict[str, Any]:
    """GET a JSON document, raising on HTTP errors."""
    r = requests.get(url, timeout=30)
    r.raise_for_status()
    body: dict[str, Any] = r.json()
    return body


@dag(dag_id="lakehouse_smoke", schedule=None, start_date=datetime(2024, 1, 1), catchup=False, tags=["smoke"])
def lakehouse_smoke() -> None:
    """Check that Trino and Polaris answer from inside the cluster."""

    @task
    def trino_info() -> str:
        """Return Trino's version, failing if the coordinator is still starting."""
        info = _get(f"{TRINO}/v1/info")
        assert info.get("starting") is False, info
        return str(info["nodeVersion"]["version"])

    @task
    def polaris_status() -> str:
        """Return Polaris's readiness status, failing unless it is ready."""
        status = str(_get(POLARIS_HEALTH).get("status"))
        assert status == "UP", status
        return status

    @task
    def report(trino_version: str, polaris: str) -> None:
        """Print what was found."""
        print(f"trino={trino_version} polaris={polaris}")

    report(trino_info(), polaris_status())


lakehouse_smoke()
