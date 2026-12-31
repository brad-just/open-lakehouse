"""The stream under test, and the cluster operations its checks need.

The platform does not deploy streaming yet (docs/streaming.md, phase 1), so these target the demo stack
(``make stream-up NAME=purchases_demo``).
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from typing import Any

from kubernetes import client
from kubernetes.stream import stream
from pydantic import BaseModel, ConfigDict

from lakehouse.models.stream import StreamSpec
from lakehouse_smoke import env


class StreamingTarget(BaseModel):
    """The stream under test (``SMOKE_STREAM``, a directory under ``streaming/``) on the demo stack."""

    model_config = ConfigDict(frozen=True)

    spec: StreamSpec
    namespace: str = "lakehouse-bench"
    kafka_selector: str = "app=dev-kafka"

    @classmethod
    def from_env(cls) -> StreamingTarget:
        """The demo stream unless ``SMOKE_STREAM`` names another."""
        name = os.environ.get("SMOKE_STREAM", "purchases_demo")
        return cls(spec=StreamSpec.from_file(env.REPO / "streaming" / name / "stream.yaml"))


@dataclass(frozen=True, slots=True)
class Sent:
    """What the producer published."""

    total: int
    duplicate: int
    malformed: int


def deployment(target: StreamingTarget) -> dict[str, Any] | None:
    """The job's FlinkDeployment, or None when it (or the operator) is not installed."""
    try:
        found: dict[str, Any] = env.custom().get_namespaced_custom_object(
            "flink.apache.org", "v1beta1", target.namespace, "flinkdeployments", target.spec.job_name
        )
    except client.ApiException as error:
        if error.status == 404:
            return None
        raise
    return found


def topic_records(target: StreamingTarget, topic: str) -> int:
    """Records ever written to a topic: the sum of its partitions' end offsets."""
    pods = env.core().list_namespaced_pod(target.namespace, label_selector=target.kafka_selector).items
    assert pods, f"no Kafka pod matches {target.kafka_selector} in {target.namespace}"
    output = stream(
        env.core().connect_get_namespaced_pod_exec,
        pods[0].metadata.name,
        target.namespace,
        command=["/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "localhost:9092", "--topic", topic],
        stderr=False,
        stdin=False,
        stdout=True,
        tty=False,
    )
    return sum(int(line.rsplit(":", 1)[1]) for line in output.splitlines() if line.startswith(f"{topic}:"))


def publish(target: StreamingTarget, image: str, run_id: str, count: int, rate: int) -> Sent:
    """Run the synthetic producer (in the job image) as a pod and report what it sent.

    Args:
        target: Stream under test.
        image: The job's image, which carries the producer and the stream's schema.
        run_id: Marks this run's events, so that they can be found in the table.
        count: Records to publish.
        rate: Records per second.

    Returns:
        The producer's own summary.
    """
    name = f"smoke-produce-{run_id.removeprefix('smoke-')}"
    args: dict[str, object] = {
        "--count": count,
        "--rate": rate,
        "--run-id": run_id,
        "--duplicate-rate": 0.01,
        "--malformed-rate": 0.01,
        "--bootstrap-servers": "dev-kafka:9092",
        "--topic": target.spec.source.topic,
        "--registry-url": "http://dev-registry:8080/apis/ccompat/v7",
        "--schema": f"/opt/streams/{target.spec.name}/{target.spec.source.schema_file}",
    }
    command = ["/opt/venv/bin/python", "-m", "lakehouse.streaming.cli"]
    command += [str(part) for pair in args.items() for part in pair]
    pod = client.V1Pod(
        metadata=client.V1ObjectMeta(name=name),
        spec=client.V1PodSpec(
            restart_policy="Never",
            enable_service_links=False,
            containers=[
                client.V1Container(name="produce", image=image, image_pull_policy="IfNotPresent", command=command)
            ],
        ),
    )
    env.core().create_namespaced_pod(target.namespace, pod)
    try:

        def finished() -> str | None:
            phase: str = env.core().read_namespaced_pod(name, target.namespace).status.phase
            return phase if phase in ("Succeeded", "Failed") else None

        phase = env.wait_for(finished, timeout=300, what="the producer pod")
        log = env.core().read_namespaced_pod_log(name, target.namespace)
        assert phase == "Succeeded", log
        total = re.search(r"sent (\d+) records", log)
        assert total, log
        kinds = dict(re.findall(r"(\w+)=(\d+)", log))
        return Sent(int(total[1]), int(kinds.get("duplicate", 0)), int(kinds.get("malformed", 0)))
    finally:
        env.core().delete_namespaced_pod(name, target.namespace)
