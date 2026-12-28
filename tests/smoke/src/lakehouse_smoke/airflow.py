"""Trigger an Airflow DAG through the REST API and wait for it."""

import requests

from lakehouse_smoke import env


def run_dag(dag_id: str, timeout: float = 300, parse_timeout: float = 240) -> dict[str, str]:
    """Unpause a DAG, trigger one run and wait for it to succeed.

    Args:
        dag_id: DAG to run.
        timeout: Seconds to wait for the run to finish.
        parse_timeout: Seconds to wait for the scheduler to parse the DAG (git-sync may still be pending).

    Returns:
        ``{"dag_run_id": ...}`` of the successful run.

    Raises:
        AssertionError: If the run fails or a wait times out.
    """
    u = env.url("airflow", "airflow-api-server", 8080)
    tok = env.wait_for(
        lambda: requests.post(f"{u}/auth/token", json={"username": "admin", "password": "admin"}, timeout=20).json()[
            "access_token"
        ],
        timeout=120,
        what="Airflow token",
    )
    h = {"Authorization": f"Bearer {tok}"}
    env.wait_for(
        lambda: requests.get(f"{u}/api/v2/dags/{dag_id}", headers=h, timeout=20).ok,
        timeout=parse_timeout,
        what=f"DAG {dag_id} to be parsed (git-sync pending, or import error)",
    )
    requests.patch(f"{u}/api/v2/dags/{dag_id}", headers=h, json={"is_paused": False}, timeout=20)
    rid = requests.post(f"{u}/api/v2/dags/{dag_id}/dagRuns", headers=h, json={"logical_date": None}, timeout=20).json()[
        "dag_run_id"
    ]

    def finished() -> bool:
        """Whether the run succeeded; raises if it failed."""
        r = requests.get(f"{u}/api/v2/dags/{dag_id}/dagRuns/{rid}", headers=h, timeout=20).json()
        if r["state"] == "failed":
            tis = requests.get(f"{u}/api/v2/dags/{dag_id}/dagRuns/{rid}/taskInstances", headers=h, timeout=20).json()
            raise AssertionError(
                f"DAG run {dag_id} failed: " + ", ".join(f"{t['task_id']}={t['state']}" for t in tis["task_instances"])
            )
        return bool(r["state"] == "success")

    env.wait_for(finished, timeout=timeout, interval=5, what=f"DAG {dag_id} success")
    return {"dag_run_id": rid}
