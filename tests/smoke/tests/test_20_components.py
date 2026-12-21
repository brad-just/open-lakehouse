"""L2: per-component health endpoints and APIs."""

import pytest
import requests
from lakehouse_smoke import env


def get(url, **kw):
    r = requests.get(url, timeout=20, **kw)
    r.raise_for_status()
    return r


@pytest.mark.component("nessie")
def test_nessie_iceberg_rest():
    u = env.url("nessie", "nessie", 19120)
    cfg = env.wait_for(lambda: get(f"{u}/iceberg/v1/config").json(), what="Nessie Iceberg REST config")
    assert "defaults" in cfg and "overrides" in cfg


@pytest.mark.component("nessie")
def test_nessie_catalog_is_persistent():
    """The catalog must live in PostgreSQL: an in-memory store silently loses every table on a pod restart."""
    cm = env.core().read_namespaced_config_map("nessie", env.namespace("nessie"))
    props = "\n".join((cm.data or {}).values())
    assert (
        "nessie.version.store.type=JDBC2" in props
    ), "Nessie is not using the JDBC2 version store (see components/nessie)"


@pytest.mark.component("trino")
def test_trino_up_and_catalogs(sql):
    u = env.url("trino", "trino", 8080)
    env.wait_for(lambda: get(f"{u}/v1/info").json().get("starting") is False, what="Trino started")
    cats = {r[0] for r in env.wait_for(lambda: sql("show catalogs"), what="show catalogs")}
    assert {"iceberg", "tpch", "tpcds"} <= cats


@pytest.mark.component("trino")
def test_trino_has_worker(sql):
    n = env.wait_for(
        lambda: sql("select count(*) from system.runtime.nodes where state='active'")[0][0], what="active Trino nodes"
    )
    assert n >= 1


@pytest.mark.component("spark-operator")
def test_spark_operator_ready():
    ns = env.namespace("spark-operator")
    for d in env.apps().list_namespaced_deployment(ns).items:
        assert (d.status.ready_replicas or 0) >= 1, f"{d.metadata.name} not ready"


@pytest.mark.component("airflow")
def test_airflow_health():
    u = env.url("airflow", "airflow-api-server", 8080)
    h = env.wait_for(lambda: get(f"{u}/api/v2/monitor/health").json(), what="Airflow health")
    for part in ("metadatabase", "scheduler", "triggerer", "dag_processor"):
        assert h[part]["status"] == "healthy", (part, h[part])


@pytest.mark.component("superset")
def test_superset_health_and_login():
    u = env.url("superset", "superset", 8088)
    env.wait_for(lambda: get(f"{u}/health").text.strip() == "OK", what="Superset /health")
    r = requests.post(
        f"{u}/api/v1/security/login", timeout=20, json={"username": "admin", "password": "admin", "provider": "db"}
    )
    assert r.status_code == 200 and "access_token" in r.json()


@pytest.mark.component("airbyte")
def test_airbyte_health():
    u = env.url("airbyte", "airbyte-airbyte-server-svc", 8001)
    assert env.wait_for(lambda: get(f"{u}/api/v1/health").json().get("available"), what="Airbyte health")


@pytest.mark.component("observability")
def test_observability_pods():
    ns = env.namespace("observability")
    pods = env.core().list_namespaced_pod(ns).items
    assert pods and all(p.status.phase in ("Running", "Succeeded") for p in pods)
