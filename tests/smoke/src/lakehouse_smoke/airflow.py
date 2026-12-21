"""Trigger an Airflow DAG through the REST API and wait for it."""

import requests

from lakehouse_smoke import env


def run_dag(dag_id: str, timeout: float = 300, parse_timeout: float = 240) -> dict:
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

    def finished():
        r = requests.get(f"{u}/api/v2/dags/{dag_id}/dagRuns/{rid}", headers=h, timeout=20).json()
        if r["state"] == "failed":
            tis = requests.get(f"{u}/api/v2/dags/{dag_id}/dagRuns/{rid}/taskInstances", headers=h, timeout=20).json()
            raise AssertionError(
                f"DAG run {dag_id} failed: " + ", ".join(f"{t['task_id']}={t['state']}" for t in tis["task_instances"])
            )
        return r["state"] == "success"

    env.wait_for(finished, timeout=timeout, interval=5, what=f"DAG {dag_id} success")
    return {"dag_run_id": rid}
