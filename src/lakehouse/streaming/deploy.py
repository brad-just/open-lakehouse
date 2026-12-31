"""Renders a stream's FlinkDeployment for the local demo stack (streaming/dev): ``python -m ... <stream dir>``."""

import json
import sys
from pathlib import Path
from typing import Any

from lakehouse.models.stream import StreamSpec

NAMESPACE = "lakehouse-bench"  # the platform prepares it for jobs: storage and catalog Secrets
IMAGE = "open-lakehouse/flink:dev"
KAFKA_BOOTSTRAP = "dev-kafka:9092"
REGISTRY_URL = "http://dev-registry:8080/apis/ccompat/v7"
CATALOG_URI = "http://polaris.polaris.svc.cluster.local:8181/api/catalog"
S3_ENDPOINT = "http://seaweedfs-all-in-one.seaweedfs.svc.cluster.local:8333"

# PythonEnvUtils logs the whole environment at INFO, credentials included.
_LOG4J = """rootLogger.level = INFO
rootLogger.appenderRef.console.ref = ConsoleAppender
appender.console.name = ConsoleAppender
appender.console.type = CONSOLE
appender.console.layout.type = PatternLayout
appender.console.layout.pattern = %d{yyyy-MM-dd HH:mm:ss,SSS} %-5p %c [] - %m%n
logger.pythonenv.name = org.apache.flink.client.python.PythonEnvUtils
logger.pythonenv.level = WARN
"""


def _secret(name: str, secret: str, key: str) -> dict[str, Any]:
    return {"name": name, "valueFrom": {"secretKeyRef": {"name": secret, "key": key}}}


def manifest(spec: StreamSpec) -> dict[str, Any]:
    """The FlinkDeployment for a stream.

    Args:
        spec: The stream.

    Returns:
        The resource as a plain mapping.
    """
    plain = {
        "AWS_REGION": "us-east-1",
        "KAFKA_BOOTSTRAP": KAFKA_BOOTSTRAP,
        "SCHEMA_REGISTRY_URL": REGISTRY_URL,
        "CATALOG_URI": CATALOG_URI,
        "S3_ENDPOINT": S3_ENDPOINT,
    }
    env: list[dict[str, Any]] = [{"name": key, "value": value} for key, value in plain.items()]
    env += [
        _secret("AWS_ACCESS_KEY_ID", "lakehouse-storage", "access-key"),
        _secret("AWS_SECRET_ACCESS_KEY", "lakehouse-storage", "secret-key"),
        _secret("CATALOG_CREDENTIAL", "lakehouse-catalog", "credential"),
        _secret("CATALOG_SCOPE", "lakehouse-catalog", "scope"),
    ]
    return {
        "apiVersion": "flink.apache.org/v1beta1",
        "kind": "FlinkDeployment",
        "metadata": {"name": spec.job_name, "namespace": NAMESPACE},
        "spec": {
            "image": IMAGE,
            "imagePullPolicy": "IfNotPresent",
            "flinkVersion": "v2_3",
            "serviceAccount": "flink",
            "flinkConfiguration": {
                "taskmanager.numberOfTaskSlots": "1",
                "execution.checkpointing.dir": f"s3://lakehouse/flink/{spec.name}/checkpoints",
                "s3.endpoint": S3_ENDPOINT,
                "s3.path.style.access": "true",
                "restart-strategy.type": "fixed-delay",
                "restart-strategy.fixed-delay.attempts": "20",
                "restart-strategy.fixed-delay.delay": "5s",
                "python.executable": "/opt/venv/bin/python",
                "python.client.executable": "/opt/venv/bin/python",
            },
            "logConfiguration": {"log4j-console.properties": _LOG4J},
            "podTemplate": {
                "spec": {"enableServiceLinks": False, "containers": [{"name": "flink-main-container", "env": env}]}
            },
            "jobManager": {"resource": {"memory": "1024m", "cpu": 0.5}},
            "taskManager": {"resource": {"memory": "1728m", "cpu": 0.5}},
            "job": {
                "jarURI": "local:///opt/flink/opt/flink-python-2.3.1.jar",
                "entryClass": "org.apache.flink.client.python.PythonDriver",
                "args": [
                    "-py",
                    "/opt/job/lakehouse/streaming/job.py",
                    "-pyfs",
                    "/opt/job",
                    "--stream",
                    f"/opt/streams/{spec.name}",
                ],
                "parallelism": 1,
                "upgradeMode": "stateless",
            },
        },
    }


if __name__ == "__main__":
    json.dump(manifest(StreamSpec.from_file(Path(sys.argv[1]) / "stream.yaml")), sys.stdout)
