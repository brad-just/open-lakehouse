"""L3: cross-component flows. Each flow cleans up after itself and uses a unique name per run."""
import os

import pytest
import requests

from lakehouse_smoke import env
from lakehouse_smoke.spark import run_spark_smoke


@pytest.fixture(scope="module")
def schema(sql, run_id):
    name = f"smoke_{run_id}"
    sql(f"create schema if not exists iceberg.{name}")
    yield name
    for (t,) in sql(f"show tables from iceberg.{name}"):
        sql(f"drop table if exists iceberg.{name}.{t}")
    sql(f"drop schema if exists iceberg.{name}")


@pytest.mark.component("trino")
@pytest.mark.flow
def test_trino_iceberg_roundtrip(sql, schema):
    """Trino -> Nessie (catalog) -> SeaweedFS/object store (data) -> Postgres (Nessie versions)."""
    sql(f"create table iceberg.{schema}.t as select * from tpch.tiny.nation")
    assert sql(f"select count(*) from iceberg.{schema}.t")[0][0] == 25
    sql(f"insert into iceberg.{schema}.t select * from tpch.tiny.nation")
    assert sql(f"select count(*) from iceberg.{schema}.t")[0][0] == 50
    # NB: Nessie's Iceberg REST service reports a single snapshot after CTAS + INSERT (observed); not asserted here.
    assert sql(f'select count(*) from iceberg.{schema}."t$files"')[0][0] >= 1


@pytest.mark.component("spark-operator")
@pytest.mark.component("trino")
@pytest.mark.flow
@pytest.mark.slow
def test_spark_writes_trino_reads(sql, run_id):
    """Spark (operator-launched) writes an Iceberg table through Nessie; Trino reads it back."""
    ns = f"smoke_spark_{run_id}"
    try:
        run_spark_smoke(run_id, ns)
        assert sql(f"select count(*) from iceberg.{ns}.t")[0][0] == 3
    finally:
        for (t,) in sql(f"show tables from iceberg.{ns}") if _schema_exists(sql, ns) else []:
            sql(f"drop table if exists iceberg.{ns}.{t}")
        sql(f"drop schema if exists iceberg.{ns}")


def _schema_exists(sql, name):
    return any(r[0] == name for r in sql("show schemas from iceberg"))


@pytest.mark.component("airflow")
@pytest.mark.flow
@pytest.mark.slow
def test_airflow_dag_run():
    """Scheduler -> KubernetesExecutor task pods -> in-cluster Trino/Nessie."""
    u = env.url("airflow", "airflow-api-server", 8080)
    tok = env.wait_for(lambda: requests.post(f"{u}/auth/token", json={"username": "admin", "password": "admin"},
                                             timeout=20).json()["access_token"], timeout=120, what="Airflow token")
    h = {"Authorization": f"Bearer {tok}"}
    env.wait_for(lambda: requests.get(f"{u}/api/v2/dags/lakehouse_smoke", headers=h, timeout=20).ok,
                 timeout=180, what="DAG lakehouse_smoke to be parsed")
    requests.patch(f"{u}/api/v2/dags/lakehouse_smoke", headers=h, json={"is_paused": False}, timeout=20)
    run = requests.post(f"{u}/api/v2/dags/lakehouse_smoke/dagRuns", headers=h, json={"logical_date": None}, timeout=20).json()
    rid = run["dag_run_id"]

    def finished():
        s = requests.get(f"{u}/api/v2/dags/lakehouse_smoke/dagRuns/{rid}", headers=h, timeout=20).json()["state"]
        assert s != "failed", "DAG run failed"
        return s == "success"

    env.wait_for(finished, timeout=300, interval=5, what="DAG run success")


@pytest.mark.component("superset")
@pytest.mark.component("trino")
@pytest.mark.flow
def test_superset_queries_trino():
    """Superset registers Trino and runs a SQL Lab query against it."""
    u = env.url("superset", "superset", 8088)
    s = requests.Session()
    tok = env.wait_for(lambda: s.post(f"{u}/api/v1/security/login", timeout=20,
                                      json={"username": "admin", "password": "admin", "provider": "db"}).json()["access_token"],
                       timeout=120, what="Superset login")
    s.headers["Authorization"] = f"Bearer {tok}"
    csrf = s.get(f"{u}/api/v1/security/csrf_token/", timeout=20).json()["result"]
    s.headers.update({"X-CSRFToken": csrf, "Referer": u})
    dbs = s.get(f"{u}/api/v1/database/", timeout=20).json()["result"]
    db = next((d["id"] for d in dbs if d["database_name"] == "trino-lakehouse"), None)
    if db is None:
        r = s.post(f"{u}/api/v1/database/", timeout=30, json={
            "database_name": "trino-lakehouse", "expose_in_sqllab": True,
            "sqlalchemy_uri": "trino://admin@trino.trino.svc.cluster.local:8080/iceberg"})
        assert r.status_code == 201, r.text
        db = r.json()["id"]
    r = s.post(f"{u}/api/v1/sqllab/execute/", timeout=120,
               json={"database_id": db, "sql": "select count(*) c from tpch.tiny.nation", "runAsync": False})
    assert r.status_code == 200 and r.json()["data"][0]["c"] == 25, r.text


@pytest.mark.component("airbyte")
@pytest.mark.flow
@pytest.mark.slow
def test_airbyte_faker_to_postgres():
    """Airbyte (public API) syncs a Faker source into Postgres; logs/state go to the object store."""
    import subprocess
    need = 4400   # replication pod requests: orchestrator 2Gi + source 1Gi + destination 1Gi (+ slack)
    free = env.free_memory_mib()
    if free < need and env.MODE == "local" and not os.environ.get("SMOKE_FORCE_AIRBYTE"):
        pytest.skip(f"only {free:.0f} MiB of schedulable memory left, a sync pod needs ~{need} MiB: scale Trino/Superset "
                    "to 0 (kubectl scale) or set SMOKE_FORCE_AIRBYTE=1")
    r = subprocess.run(["bash", str(env.REPO / "scripts/airbyte-sync-test.sh")], capture_output=True, text=True, timeout=1500)
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-1500:]
    assert "users|500" in r.stdout
