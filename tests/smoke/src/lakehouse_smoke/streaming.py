"""The stream under test (``make stream-up``), and the cluster operations the streaming checks need."""

from __future__ import annotations

import os
import re
import time
import uuid
from dataclasses import dataclass
from typing import Any

import requests
from kubernetes import client
from pydantic import BaseModel, ConfigDict

from lakehouse.models.stream import StreamSpec
from lakehouse.streaming.client_pod import NAMESPACE, client_pod
from lakehouse_smoke import env


class StreamingTarget(BaseModel):
    """The stream under test (``SMOKE_STREAM``, a directory under ``streaming/``)."""

    model_config = ConfigDict(frozen=True)

    spec: StreamSpec
    namespace: str = "streams"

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


def run_client(name: str, args: list[str], timeout: float = 300) -> str:
    """Run Python once in the job image, inside the cluster, with the streaming contract in its environment.

    Args:
        name: Pod name; the pod is deleted afterwards.
        args: Interpreter arguments.
        timeout: Seconds to wait for it to finish.

    Returns:
        The pod's log.

    Raises:
        AssertionError: If the pod fails or does not finish.
    """
    env.core().create_namespaced_pod(NAMESPACE, client_pod(name, args))
    try:

        def finished() -> str | None:
            phase: str = env.core().read_namespaced_pod(name, NAMESPACE).status.phase
            return phase if phase in ("Succeeded", "Failed") else None

        phase = env.wait_for(finished, timeout=timeout, what=f"pod {name}")
        log: str = env.core().read_namespaced_pod_log(name, NAMESPACE)
        assert phase == "Succeeded", log
        return log
    finally:
        env.core().delete_namespaced_pod(name, NAMESPACE)


def topic_records(topic: str) -> int:
    """Records ever written to a topic."""
    log = run_client(f"smoke-count-{uuid.uuid4().hex[:8]}", ["-m", "lakehouse.streaming.topics", "count", topic])
    found = re.search(rf"^{re.escape(topic)}=(\d+)$", log, re.MULTILINE)
    assert found, log
    return int(found[1])


def kill(target: StreamingTarget, component: str) -> str:
    """Delete the job's running JobManager or TaskManager pod without grace, like a node failure.

    Args:
        target: Stream under test.
        component: ``jobmanager`` or ``taskmanager``.

    Returns:
        Name of the deleted pod.
    """
    selector = f"app={target.spec.job_name},component={component}"
    pods = env.core().list_namespaced_pod(target.namespace, label_selector=selector).items
    running = [pod.metadata.name for pod in pods if pod.status.phase == "Running"]
    assert running, f"no running {component} of {target.spec.job_name}"
    env.core().delete_namespaced_pod(running[0], target.namespace, grace_period_seconds=0)
    return str(running[0])


def sources(target: StreamingTarget) -> list[str]:
    """The operators of the running job that read from outside, from Flink's own description of its plan.

    Args:
        target: Stream under test.

    Returns:
        Description of each operator that has no input.
    """
    api = env.url(target.namespace, f"{target.spec.job_name}-rest", 8081)
    (job,) = [j for j in requests.get(f"{api}/jobs", timeout=30).json()["jobs"] if j["status"] == "RUNNING"]
    nodes = requests.get(f"{api}/jobs/{job['id']}/plan", timeout=30).json()["plan"]["nodes"]
    return [node["description"] for node in nodes if not node.get("inputs")]


def upgrade_from_savepoint(target: StreamingTarget, timeout: float = 900) -> str:
    """Restart the job through a savepoint, as an upgrade with ``upgradeMode: savepoint`` does.

    Args:
        target: Stream under test.
        timeout: Seconds to wait for the job to run again.

    Returns:
        Path of the savepoint the job was restored from.
    """
    _patch(target, {"restartNonce": time.time_ns() // 10**9, "job": {"upgradeMode": "savepoint"}})
    try:

        def restored() -> str | None:
            job = deployment(target) or {}
            status = job.get("status", {})
            settled = status.get("observedGeneration") == job["metadata"]["generation"]
            stable = status.get("reconciliationStatus", {}).get("state") == "DEPLOYED"
            state = status.get("jobStatus", {})
            return state.get("upgradeSavepointPath") if settled and stable and state.get("state") == "RUNNING" else None

        return env.wait_for(restored, timeout=timeout, what=f"{target.spec.job_name} to run from a savepoint") or ""
    finally:
        _patch(target, {"job": {"upgradeMode": "last-state"}})


def _patch(target: StreamingTarget, spec: dict[str, Any]) -> None:
    env.custom().patch_namespaced_custom_object(
        "flink.apache.org", "v1beta1", target.namespace, "flinkdeployments", target.spec.job_name, {"spec": spec}
    )


def publish(target: StreamingTarget, run_id: str, count: int, rate: int) -> Sent:
    """Run the synthetic producer as a pod and report what it sent.

    Publishing the same run twice repeats every event of it, with the same ``event_id``.

    Args:
        target: Stream under test.
        run_id: Marks this run's events, so that they can be found in the table.
        count: Records to publish.
        rate: Records per second.

    Returns:
        The producer's own summary.
    """
    args: dict[str, object] = {
        "--count": count,
        "--rate": rate,
        "--run-id": run_id,
        "--duplicate-rate": 0.01,
        "--malformed-rate": 0.01,
        "--topic": target.spec.source.topic,
    }
    command = ["-m", "lakehouse.streaming.cli", "--avro", *(str(part) for pair in args.items() for part in pair)]
    log = run_client(f"smoke-produce-{uuid.uuid4().hex[:8]}", command)
    total = re.search(r"sent (\d+) records", log)
    assert total, log
    kinds = dict(re.findall(r"(\w+)=(\d+)", log))
    return Sent(int(total[1]), int(kinds.get("duplicate", 0)), int(kinds.get("malformed", 0)))
