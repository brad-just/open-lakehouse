"""Run a tiny Iceberg write as a SparkApplication (spark-operator) and wait for it."""

from __future__ import annotations

import os
import time

from kubernetes import client

from lakehouse_smoke import env

NS = "lakehouse-bench"  # the namespace the platform chart prepares for jobs (storage secret + spark-operator watch)

SCRIPT = """
import os
import sys
from pyspark.sql import SparkSession
ns = sys.argv[1]
s = (
    SparkSession.builder.appName("smoke")
    .config("spark.sql.catalog.lakehouse.credential", os.environ["CATALOG_CREDENTIAL"])
    .config("spark.sql.catalog.lakehouse.scope", os.environ["CATALOG_SCOPE"])
    .getOrCreate()
)
s.sql(f"CREATE NAMESPACE IF NOT EXISTS lakehouse.{ns}")
s.sql(f"CREATE TABLE lakehouse.{ns}.t (id int, v string) USING iceberg")
s.sql(f"INSERT INTO lakehouse.{ns}.t VALUES (1,'a'),(2,'b'),(3,'c')")
assert s.sql(f"SELECT count(*) FROM lakehouse.{ns}.t").collect()[0][0] == 3
"""


def _storage_conf() -> dict[str, str]:
    backend = env.profile().storage.backend
    conf = {}
    for line in (env.REPO / f"backends/storage/{backend}/spark-conf.properties").read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            k, v = line.split("=", 1)
            conf[k] = v
    return conf


def run_spark_smoke(run_id: str, ns: str, timeout: int = 420) -> None:
    name = f"smoke-{run_id}"
    cm = client.V1ConfigMap(metadata=client.V1ObjectMeta(name=name), data={"smoke.py": SCRIPT})
    env.core().create_namespaced_config_map(NS, cm)
    refs = {
        "CATALOG_CREDENTIAL": {"name": "lakehouse-catalog", "key": "credential"},
        "CATALOG_SCOPE": {"name": "lakehouse-catalog", "key": "scope"},
    }
    if env.profile().storage.backend == "seaweedfs":
        refs |= {
            "AWS_ACCESS_KEY_ID": {"name": "lakehouse-storage", "key": "access-key"},
            "AWS_SECRET_ACCESS_KEY": {"name": "lakehouse-storage", "key": "secret-key"},
        }
    secret_env = {"envSecretKeyRefs": refs}
    mount = {"volumeMounts": [{"name": "script", "mountPath": "/opt/smoke"}]}
    conf = {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.lakehouse": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.lakehouse.type": "rest",
        "spark.sql.catalog.lakehouse.uri": "http://polaris.polaris.svc.cluster.local:8181/api/catalog",
        "spark.sql.catalog.lakehouse.warehouse": "lakehouse",
        # Spark's default pattern misses "credential", which would show the catalog secret in the UI and logs.
        "spark.redaction.regex": "(?i)secret|password|token|access[.]?key|credential",
        **_storage_conf(),
    }
    app = {
        "apiVersion": "sparkoperator.k8s.io/v1beta2",
        "kind": "SparkApplication",
        "metadata": {"name": name, "namespace": NS},
        "spec": {
            "type": "Python",
            "mode": "cluster",
            "sparkVersion": "3.5.3",
            "imagePullPolicy": "IfNotPresent",
            "image": os.environ.get("SMOKE_SPARK_IMAGE", "open-lakehouse/spark-bench:dev"),
            "mainApplicationFile": "local:///opt/smoke/smoke.py",
            "arguments": [ns],
            "restartPolicy": {"type": "Never"},
            "sparkConf": conf,
            "volumes": [{"name": "script", "configMap": {"name": name}}],
            "driver": {
                "cores": 1,
                "coreRequest": "100m",
                "memory": "512m",
                "serviceAccount": "spark",
                "env": [{"name": "AWS_REGION", "value": "us-east-1"}],
                **secret_env,
                **mount,
            },
            "executor": {
                "instances": 1,
                "cores": 1,
                "coreRequest": "100m",
                "memory": "512m",
                "env": [{"name": "AWS_REGION", "value": "us-east-1"}],
                **secret_env,
                **mount,
            },
        },
    }
    api = env.custom()
    api.create_namespaced_custom_object("sparkoperator.k8s.io", "v1beta2", NS, "sparkapplications", app)
    try:
        deadline = time.time() + timeout
        while time.time() < deadline:
            o = api.get_namespaced_custom_object("sparkoperator.k8s.io", "v1beta2", NS, "sparkapplications", name)
            state = (o.get("status") or {}).get("applicationState", {}).get("state")
            if state == "COMPLETED":
                return
            if state in ("FAILED", "SUBMISSION_FAILED"):
                log = env.core().read_namespaced_pod_log(f"{name}-driver", NS, tail_lines=40)
                raise AssertionError(f"SparkApplication {state}:\n{log}")
            time.sleep(5)
        pods = [
            f"{p.metadata.name}:{p.status.phase}"
            for p in env.core().list_namespaced_pod(NS).items
            if p.metadata.name.startswith(("smoke-", f"{name}"))
        ]
        raise AssertionError(
            f"SparkApplication timed out (state={state}); pods={pods}. Pending pods usually mean "
            "the node is out of memory"
        )
    finally:
        api.delete_namespaced_custom_object("sparkoperator.k8s.io", "v1beta2", NS, "sparkapplications", name)
        env.core().delete_namespaced_config_map(name, NS)
