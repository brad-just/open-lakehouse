"""L1: the Postgres and storage contracts (docs/contracts.md) hold for every consumer."""

import boto3
import psycopg
import pytest
from botocore.config import Config
from lakehouse_smoke import env

DB_KEYS = {"host", "port", "database", "username", "password", "jdbc-url", "uri", "connection"}


def consumers(kind):
    return [c for c, v in env.registry().items() if kind in v.uses and env.enabled(c)]


CATALOG_KEYS = {
    "uri",
    "oauth2-server-uri",
    "warehouse",
    "access-level",
    "client-id",
    "client-secret",
    "credential",
    "scope",
}


def catalog_consumers():
    return [c for c, v in env.registry().items() if v.catalog and env.enabled(c)]


@pytest.mark.parametrize("comp", catalog_consumers() or [pytest.param("none", marks=pytest.mark.skip)])
def test_catalog_contract(comp):
    """Every component that declares a catalog access level gets Secret lakehouse-catalog for exactly that level."""
    s = env.wait_for(lambda: env.secret(env.namespace(comp), "lakehouse-catalog"), what="lakehouse-catalog")
    assert set(s) >= CATALOG_KEYS, f"lakehouse-catalog missing keys {CATALOG_KEYS - set(s)}"
    assert s["access-level"] == env.registry()[comp].catalog
    assert s["scope"] == f"PRINCIPAL_ROLE:lakehouse-{s['access-level']}"


@pytest.mark.parametrize("comp", consumers("postgres") or [pytest.param("none", marks=pytest.mark.skip)])
def test_postgres_contract(comp):
    ns = env.namespace(comp)
    s = env.wait_for(lambda: env.secret(ns, f"{comp}-db"), what=f"secret {comp}-db")
    assert set(s) >= DB_KEYS, f"{comp}-db missing keys {DB_KEYS - set(s)}"
    if env.profile().postgres.backend != "in-cluster":
        pytest.skip("login check implemented for the in-cluster Postgres only")

    def login():
        host, port = env.endpoint(
            "lakehouse-system", "lakehouse-pg-rw", 5432
        )  # re-resolved: the forward may have been restarted
        with psycopg.connect(
            host=host, port=port, dbname=s["database"], user=s["username"], password=s["password"], connect_timeout=15
        ) as conn:
            return conn.execute("select 1").fetchone() == (1,)

    assert env.wait_for(login, timeout=60, interval=2, what=f"{comp} login to Postgres")


@pytest.mark.parametrize("comp", consumers("storage") or [pytest.param("none", marks=pytest.mark.skip)])
def test_storage_contract(comp):
    s = env.wait_for(lambda: env.secret(env.namespace(comp), "lakehouse-storage"), what="lakehouse-storage")
    assert {"endpoint", "bucket"} <= set(s)


@pytest.mark.component("kafka")
def test_streaming_contract():
    """Jobs find the broker, their own credentials and the registry in Secret lakehouse-streaming."""
    s = env.wait_for(lambda: env.secret("lakehouse-bench", "lakehouse-streaming"), what="lakehouse-streaming")
    assert set(s) >= {
        "bootstrap-servers",
        "security-protocol",
        "sasl-mechanism",
        "username",
        "password",
        "registry-url",
    }


@pytest.mark.component("seaweedfs")
def test_s3_roundtrip(run_id):
    s = env.secret(env.namespace("polaris"), "lakehouse-storage")
    h, p = env.endpoint("seaweedfs", "seaweedfs-all-in-one", 8333)
    c = boto3.client(
        "s3",
        endpoint_url=f"http://{h}:{p}",
        aws_access_key_id=s["access-key"],
        aws_secret_access_key=s["secret-key"],
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 2}),
    )
    key = f"smoke/{run_id}.txt"
    c.put_object(Bucket=s["bucket"], Key=key, Body=b"hello")
    assert c.get_object(Bucket=s["bucket"], Key=key)["Body"].read() == b"hello"
    c.delete_object(Bucket=s["bucket"], Key=key)
