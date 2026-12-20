"""Platform smoke DAG, shipped with the platform chart (ConfigMap `airflow-dags`).

Runs on the KubernetesExecutor (each task is its own pod) and exercises in-cluster connectivity from Airflow to
Trino and Nessie. Dependency-free on purpose (stdlib only). Replace with real DAG delivery (git-sync) for real work.
"""
import json
import urllib.request
from datetime import datetime

from airflow.sdk import dag, task

TRINO = "http://trino.trino.svc.cluster.local:8080"
NESSIE = "http://nessie.nessie.svc.cluster.local:19120"


def _get(url, headers=None):
    req = urllib.request.Request(url, headers=headers or {})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read())


@dag(dag_id="lakehouse_smoke", schedule=None, start_date=datetime(2024, 1, 1), catchup=False, tags=["smoke"])
def lakehouse_smoke():
    @task
    def trino_info():
        info = _get(f"{TRINO}/v1/info")
        assert info.get("starting") is False, info
        return info["nodeVersion"]["version"]

    @task
    def nessie_config():
        cfg = _get(f"{NESSIE}/api/v2/config")
        return cfg.get("defaultBranch")

    @task
    def report(trino_version, branch):
        print(f"trino={trino_version} nessie default branch={branch}")

    report(trino_info(), nessie_config())


lakehouse_smoke()
