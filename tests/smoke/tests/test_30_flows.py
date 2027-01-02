"""L3: cross-component flows. Each flow cleans up after itself and uses a unique name per run."""

import os

import pytest
import requests
from lakehouse_smoke import env
from lakehouse_smoke.airflow import run_dag
from lakehouse_smoke.polaris import CatalogSession
from lakehouse_smoke.spark import run_spark_smoke

from lakehouse.maintenance.launcher import LauncherSettings, MaintenanceLauncher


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
    """Trino -> Polaris (catalog) -> SeaweedFS/object store (data) -> Postgres (catalog state)."""
    sql(f"create table iceberg.{schema}.t as select * from tpch.tiny.nation")
    assert sql(f"select count(*) from iceberg.{schema}.t")[0][0] == 25
    sql(f"insert into iceberg.{schema}.t select * from tpch.tiny.nation")
    assert sql(f"select count(*) from iceberg.{schema}.t")[0][0] == 50
    assert sql(f'select count(*) from iceberg.{schema}."t$files"')[0][0] >= 1


@pytest.mark.component("spark-operator")
@pytest.mark.component("trino")
@pytest.mark.flow
@pytest.mark.slow
def test_spark_writes_trino_reads(sql, run_id):
    """Spark (operator-launched) writes an Iceberg table through Polaris; Trino reads it back."""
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


@pytest.mark.component("polaris")
@pytest.mark.flow
def test_catalog_access_levels_are_enforced(run_id):
    """Read cannot write, ingest is confined to bronze, stream to bronze and silver, and admin manages content."""
    admin, ingest, stream, read = (CatalogSession.open(lvl) for lvl in ("admin", "ingest", "stream", "read"))
    name = f"acl_{run_id}"
    try:
        assert read.request("GET", "/namespaces").status_code == 200
        assert read.request("POST", "/namespaces", {"namespace": [name]}).status_code == 403
        assert ingest.create_table("bronze", f"t_{run_id}").status_code == 200
        assert ingest.create_table("silver", f"t_{run_id}").status_code == 403
        assert read.create_table("bronze", f"u_{run_id}").status_code == 403
        for namespace, status in (("bronze", 200), ("silver", 200), ("gold", 403)):
            assert stream.create_table(namespace, f"s_{run_id}").status_code == status, namespace
        # It shares silver with dbt, so it must not be able to remove a table.
        assert stream.request("DELETE", f"/namespaces/silver/tables/s_{run_id}").status_code == 403
        assert admin.request("POST", "/namespaces", {"namespace": [name]}).status_code == 200
    finally:
        for table in (f"bronze/tables/t_{run_id}", f"bronze/tables/s_{run_id}", f"silver/tables/s_{run_id}"):
            admin.request("DELETE", f"/namespaces/{table}?purgeRequested=true")
        admin.request("DELETE", f"/namespaces/{name}")


@pytest.mark.component("airflow")
@pytest.mark.flow
@pytest.mark.slow
def test_airflow_dag_run():
    """git-sync -> scheduler -> KubernetesExecutor task pods -> in-cluster Trino/Polaris."""
    run_dag("lakehouse_smoke")


@pytest.mark.component("airflow")
@pytest.mark.component("trino")
@pytest.mark.component("stream-jobs")
@pytest.mark.flow
@pytest.mark.slow
def test_stream_gold_counts_every_event_once(sql):
    """Airflow -> dbt builds gold from the silver table a stream wrote. The stream need not be running."""
    if not sql("show tables from iceberg.silver like 'purchases_demo'"):
        pytest.skip("no silver table yet: run `make stream-up NAME=purchases_demo` and send events")
    events = "select count(distinct event_id) from iceberg.silver.purchases_demo"
    before = sql(events)[0][0]
    run_dag("stream_purchases_demo", timeout=900)
    counted = sql("select sum(purchases) from iceberg.gold.purchases_demo_hourly")[0][0]
    assert before <= counted <= sql(events)[0][0]


@pytest.mark.component("superset")
@pytest.mark.component("trino")
@pytest.mark.flow
def test_superset_queries_trino():
    """Superset registers Trino and runs a SQL Lab query against it."""
    u = env.url("superset", "superset", 8088)
    s = requests.Session()
    tok = env.wait_for(
        lambda: s.post(
            f"{u}/api/v1/security/login", timeout=20, json={"username": "admin", "password": "admin", "provider": "db"}
        ).json()["access_token"],
        timeout=120,
        what="Superset login",
    )
    s.headers["Authorization"] = f"Bearer {tok}"
    csrf = s.get(f"{u}/api/v1/security/csrf_token/", timeout=20).json()["result"]
    s.headers.update({"X-CSRFToken": csrf, "Referer": u})
    dbs = s.get(f"{u}/api/v1/database/", timeout=20).json()["result"]
    db = next((d["id"] for d in dbs if d["database_name"] == "trino-lakehouse"), None)
    if db is None:
        r = s.post(
            f"{u}/api/v1/database/",
            timeout=30,
            json={
                "database_name": "trino-lakehouse",
                "expose_in_sqllab": True,
                "sqlalchemy_uri": "trino://admin@trino.trino.svc.cluster.local:8080/iceberg",
            },
        )
        assert r.status_code == 201, r.text
        db = r.json()["id"]
    r = s.post(
        f"{u}/api/v1/sqllab/execute/",
        timeout=120,
        json={"database_id": db, "sql": "select count(*) c from tpch.tiny.nation", "runAsync": False},
    )
    assert r.status_code == 200 and r.json()["data"][0]["c"] == 25, r.text


def _airbyte_connection_exists(name: str) -> bool:
    u = env.url("airbyte", "airbyte-airbyte-server-svc", 8001)
    data = requests.get(f"{u}/api/public/v1/connections?limit=500", timeout=30).json().get("data", [])
    return any(c["name"] == name for c in data)


@pytest.mark.component("airbyte")
@pytest.mark.component("airflow")
@pytest.mark.component("trino")
@pytest.mark.flow
@pytest.mark.slow
def test_medallion_pipeline_faker_demo(sql):
    """Airflow -> Airbyte sync into Iceberg bronze -> Trino builds silver and gold -> row-count checks."""
    if not (env.REPO / "pipelines/faker_demo/pipeline.yaml").exists():
        pytest.skip("pipelines/faker_demo is not present")
    if not _airbyte_connection_exists("faker_demo"):
        pytest.skip("Airbyte connection 'faker_demo' is not registered: run `make ingest-apply` first")
    need = 4400  # replication pod requests: orchestrator 2Gi + source 1Gi + destination 1Gi (+ slack)
    free = env.free_memory_mib()
    if free < need and env.MODE == "local" and not os.environ.get("SMOKE_FORCE_AIRBYTE"):
        pytest.skip(
            f"only {free:.0f} MiB of schedulable memory left, a sync pod needs ~{need} MiB: scale Trino/Superset "
            "to 0 (kubectl scale) or set SMOKE_FORCE_AIRBYTE=1"
        )
    run_dag("pipeline_faker_demo", timeout=1500)
    assert sql("select count(*) from iceberg.bronze.faker_demo_users")[0][0] == 500
    assert sql("select count(*) from iceberg.silver.users")[0][0] == 500
    assert sql("select count(*) from iceberg.gold.sales_by_product")[0][0] > 0


@pytest.mark.component("spark-operator")
@pytest.mark.component("trino")
@pytest.mark.flow
@pytest.mark.slow
def test_maintenance_compacts_and_expires(sql, run_id):
    """The maintenance job finds a table by listing its namespace, compacts it and expires old snapshots."""
    ns = f"smoke_maint_{run_id}"
    storage = env.profile().storage
    launcher = MaintenanceLauncher(
        env.custom(),
        lambda pod, namespace: env.core().read_namespaced_pod_log(pod, namespace),
        LauncherSettings(
            storage_backend=storage.backend,
            region=(storage.model_extra or {}).get("region", "us-east-1"),
            memory="512m",
            timeout_seconds=600,
        ),
        env.REPO,
    )
    table = f"iceberg.{ns}.t"
    try:
        sql(f"create schema iceberg.{ns}")
        sql(f"create table {table} (i int)")
        for i in range(5):
            sql(f"insert into {table} values ({i})")
        # Zero retention only for this throwaway namespace, so that expiry has something to remove.
        report = launcher.run("daily", ["--namespace", ns, "--retention-seconds", "0"])
        assert "finished: 0 failed" in report, report
        assert sql(f"select count(*), sum(i) from {table}") == [[5, 10]]
        assert sql(f'select count(*) from iceberg.{ns}."t$files"')[0][0] == 1
        assert sql(f'select count(*) from iceberg.{ns}."t$snapshots"')[0][0] == 1
        # Orphan listing must be able to read this object store; it deletes nothing.
        report = launcher.run("weekly", ["--namespace", ns])
        assert "remove_orphan_files" in report and "finished: 0 failed" in report, report
    finally:
        sql(f"drop table if exists {table}")
        sql(f"drop schema if exists iceberg.{ns}")
