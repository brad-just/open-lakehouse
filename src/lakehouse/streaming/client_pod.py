"""One-off client pods for feeding and testing streams (``make stream-send``, the smoke tests).

Kafka advertises in-cluster addresses, which a port-forward cannot follow, so clients run inside the cluster.
``python -m lakehouse.streaming.client_pod <name> <arg>...`` prints a pod that runs ``python <arg>...`` once.
"""

import json
import sys
from collections.abc import Sequence
from typing import Any

from lakehouse.streaming.connection import SECRET_ENV

NAMESPACE = "lakehouse-bench"  # its Kafka user may use any topic; the jobs have their own (docs/contracts.md)
IMAGE = "open-lakehouse/flink:dev"
PYTHON = "/opt/venv/bin/python"


def client_pod(name: str, args: Sequence[str]) -> dict[str, Any]:
    """A pod that runs Python once in the job image, with the streaming contract in its environment.

    Args:
        name: Pod name.
        args: Arguments for the interpreter, e.g. ``["-m", "lakehouse.streaming.topics", "count", "t"]``.

    Returns:
        The resource as a plain mapping.
    """
    env = [
        {"name": variable, "valueFrom": {"secretKeyRef": {"name": "lakehouse-streaming", "key": key}}}
        for variable, key in SECRET_ENV.items()
    ]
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
                    "env": env,
                }
            ],
        },
    }


def main(argv: Sequence[str]) -> int:
    """Entry point; returns the process exit code."""
    if len(argv) < 2:
        print(__doc__, file=sys.stderr)
        return 2
    json.dump(client_pod(argv[0], argv[1:]), sys.stdout)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
