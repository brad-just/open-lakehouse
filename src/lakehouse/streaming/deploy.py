"""Renders Kubernetes manifests for running a stream by hand on the ``local`` profile, until the job chart (phase 2).

``python -m lakehouse.streaming.deploy job <stream dir>`` prints the FlinkDeployment;
``python -m lakehouse.streaming.deploy pod <name> <arg>...`` prints a one-off client pod running ``python <arg>...``.
"""

import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from lakehouse.models.stream import StreamSpec
from lakehouse.streaming.connection import SECRET_ENV

NAMESPACE = "lakehouse-bench"  # the platform prepares it for jobs: storage, catalog and streaming Secrets
IMAGE = "open-lakehouse/flink:dev"
PYTHON = "/opt/venv/bin/python"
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


def _streaming_env() -> list[dict[str, Any]]:
    return [_secret(variable, "lakehouse-streaming", key) for variable, key in SECRET_ENV.items()]


def client_pod(name: str, args: Sequence[str]) -> dict[str, Any]:
    """A pod that runs Python once in the job image, with the streaming contract in its environment.

    Args:
        name: Pod name.
        args: Arguments for the interpreter, e.g. ``["-m", "lakehouse.streaming.topics", "count", "t"]``.

    Returns:
        The resource as a plain mapping.
    """
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": name, "namespace": NAMESPACE},
        "spec": {
            "restartPolicy": "Never",
            "enableServiceLinks": False,
            "containers": [
                {
                    "name": "client",
                    "image": IMAGE,
                    "imagePullPolicy": "IfNotPresent",
                    "command": [PYTHON, *args],
                    "env": _streaming_env(),
                }
            ],
        },
    }


def manifest(spec: StreamSpec) -> dict[str, Any]:
    """The FlinkDeployment for a stream.

    Args:
        spec: The stream.

    Returns:
        The resource as a plain mapping.
    """
    plain = {
        "AWS_REGION": "us-east-1",
        "CATALOG_URI": CATALOG_URI,
        "S3_ENDPOINT": S3_ENDPOINT,
    }
    env: list[dict[str, Any]] = [{"name": key, "value": value} for key, value in plain.items()]
    env += _streaming_env()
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
                "python.executable": PYTHON,
                "python.client.executable": PYTHON,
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


def main(argv: Sequence[str]) -> int:
    """Entry point; returns the process exit code."""
    match argv:
        case ["job", stream_dir]:
            rendered = manifest(StreamSpec.from_file(Path(stream_dir) / "stream.yaml"))
        case ["pod", name, *args] if args:
            rendered = client_pod(name, args)
        case _:
            print(__doc__, file=sys.stderr)
            return 2
    json.dump(rendered, sys.stdout)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
