"""Submits the maintenance job as a SparkApplication and waits for it (used by the Airflow DAG and the smoke test)."""

import logging
import os
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any, Protocol, Self

from pydantic import BaseModel, ConfigDict, Field

log = logging.getLogger(__name__)

GROUP, VERSION, PLURAL = "sparkoperator.k8s.io", "v1beta2", "sparkapplications"


class MaintenanceError(RuntimeError):
    """The job did not complete."""


class LauncherSettings(BaseModel):
    """Where and how the job runs.

    Attributes:
        storage_backend: The profile's storage backend; selects ``backends/storage/<b>/spark-conf.properties``.
        region: Object storage region; replaces ``${AWS_REGION}`` in those settings.
        image: Spark image containing the job.
        image_pull_policy: Kubernetes pull policy.
        namespace: Namespace the platform prepares for Spark jobs (secrets and ``spark`` service account).
        memory: Driver and executor memory.
        executors: Executor pods; 0 runs everything in the driver, for clusters with no room for a second pod.
        timeout_seconds: How long to wait for the job.
    """

    model_config = ConfigDict(frozen=True)

    storage_backend: str = "seaweedfs"
    region: str = "us-east-1"
    image: str = "open-lakehouse/spark:dev"
    image_pull_policy: str = "IfNotPresent"
    namespace: str = "lakehouse-bench"
    memory: str = "1g"
    executors: int = Field(default=1, ge=0)
    timeout_seconds: int = 3600

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> Self:
        """Read ``STORAGE_BACKEND``, ``STORAGE_REGION`` and the ``MAINTENANCE_*`` variables.

        Args:
            environ: Mapping to read; defaults to ``os.environ``.

        Returns:
            The settings, with defaults for unset variables.
        """
        env = os.environ if environ is None else environ
        names = {
            "storage_backend": "STORAGE_BACKEND",
            "region": "STORAGE_REGION",
            "image": "MAINTENANCE_IMAGE",
            "image_pull_policy": "MAINTENANCE_IMAGE_PULL_POLICY",
            "executors": "MAINTENANCE_EXECUTORS",
        }
        return cls.model_validate({field: env[name] for field, name in names.items() if env.get(name)})


class CustomObjects(Protocol):
    """The part of the Kubernetes ``CustomObjectsApi`` the launcher uses."""

    def create_namespaced_custom_object(
        self, group: str, version: str, namespace: str, plural: str, body: dict[str, Any]
    ) -> Any:  # noqa: ANN401
        """Create an object."""
        ...

    def get_namespaced_custom_object(
        self, group: str, version: str, namespace: str, plural: str, name: str
    ) -> Any:  # noqa: ANN401
        """Read an object."""
        ...

    def delete_namespaced_custom_object(
        self, group: str, version: str, namespace: str, plural: str, name: str
    ) -> Any:  # noqa: ANN401
        """Delete an object."""
        ...


class MaintenanceLauncher:
    """Runs the maintenance job once."""

    def __init__(
        self,
        api: CustomObjects,
        driver_log: Callable[[str, str], str],
        settings: LauncherSettings,
        repo_root: Path,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """Create the launcher.

        Args:
            api: Kubernetes custom objects API.
            driver_log: Returns the log of a pod given its name and namespace.
            settings: Where and how to run.
            repo_root: Checkout holding ``backends/``.
            sleep: Pause function.
            clock: Monotonic time in seconds.
        """
        self._api = api
        self._driver_log = driver_log
        self._settings = settings
        self._repo_root = repo_root
        self._sleep = sleep
        self._clock = clock

    def manifest(self, name: str, arguments: Sequence[str]) -> dict[str, Any]:
        """The SparkApplication to submit.

        Args:
            name: Object name.
            arguments: Arguments of the job.

        Returns:
            The manifest.

        Raises:
            OSError: If the storage backend has no Spark settings.
        """
        s = self._settings
        properties = self._repo_root / "backends" / "storage" / s.storage_backend / "spark-conf.properties"
        # Spark does not expand environment variables in its settings (bench/run.sh does it with envsubst).
        text = properties.read_text().replace("${AWS_REGION}", s.region)
        lines = [line.strip() for line in text.splitlines()]
        conf = dict(line.split("=", 1) for line in lines if line and not line.startswith("#"))
        secrets = {
            "CATALOG_CREDENTIAL": {"name": "lakehouse-catalog", "key": "credential"},
            "CATALOG_SCOPE": {"name": "lakehouse-catalog", "key": "scope"},
        }
        # Static object-store keys exist only for the in-cluster store; cloud backends use workload identity.
        if s.storage_backend == "seaweedfs":
            secrets |= {
                "AWS_ACCESS_KEY_ID": {"name": "lakehouse-storage", "key": "access-key"},
                "AWS_SECRET_ACCESS_KEY": {"name": "lakehouse-storage", "key": "secret-key"},
            }
        pod = {
            "cores": 1,
            "coreRequest": "100m",
            "memory": s.memory,
            "env": [{"name": "AWS_REGION", "value": s.region}],
            "envSecretKeyRefs": secrets,
        }
        return {
            "apiVersion": f"{GROUP}/{VERSION}",
            "kind": "SparkApplication",
            "metadata": {"name": name, "namespace": s.namespace},
            "spec": {
                "type": "Python",
                "mode": "cluster",
                "sparkVersion": "3.5.3",
                "image": s.image,
                "imagePullPolicy": s.image_pull_policy,
                "mainApplicationFile": "local:///opt/maintenance/spark_job.py",
                "arguments": [*arguments, *(["--driver-only"] if s.executors == 0 else [])],
                "restartPolicy": {"type": "Never"},
                "sparkConf": {
                    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
                    "spark.sql.catalog.lakehouse": "org.apache.iceberg.spark.SparkCatalog",
                    "spark.sql.catalog.lakehouse.type": "rest",
                    "spark.sql.catalog.lakehouse.uri": "http://polaris.polaris.svc.cluster.local:8181/api/catalog",
                    "spark.sql.catalog.lakehouse.warehouse": "lakehouse",
                    # Spark's default pattern misses "credential", which would show the catalog secret in the logs.
                    "spark.redaction.regex": "(?i)secret|password|token|access[.]?key|credential",
                    **conf,
                },
                "driver": {**pod, "serviceAccount": "spark"},
                # The operator requires at least one; with --driver-only the job never asks for it.
                "executor": {**pod, "instances": max(1, s.executors)},
            },
        }

    def run(self, mode: str, arguments: Sequence[str] = ()) -> str:
        """Submit the job, wait, and clean up.

        Args:
            mode: ``hourly``, ``daily`` or ``weekly``.
            arguments: Extra job arguments.

        Returns:
            The job's report lines.

        Raises:
            MaintenanceError: If a table failed, the job failed or it timed out.
        """
        s = self._settings
        name = f"maintenance-{mode}-{uuid.uuid4().hex[:6]}"
        body = self.manifest(name, ["--mode", mode, *arguments])
        self._api.create_namespaced_custom_object(GROUP, VERSION, s.namespace, PLURAL, body)
        try:
            state = self._wait(name)
            report = "\n".join(
                line for line in self._driver_log(f"{name}-driver", s.namespace).splitlines() if "MAINTENANCE" in line
            )
            log.info("%s\n%s", name, report)
            if state != "COMPLETED":
                raise MaintenanceError(f"{name} ended {state}:\n{report}")
            return report
        finally:
            self._api.delete_namespaced_custom_object(GROUP, VERSION, s.namespace, PLURAL, name)

    def _wait(self, name: str) -> str:
        s = self._settings
        deadline = self._clock() + s.timeout_seconds
        while self._clock() < deadline:
            app = self._api.get_namespaced_custom_object(GROUP, VERSION, s.namespace, PLURAL, name)
            state = str((app.get("status") or {}).get("applicationState", {}).get("state", ""))
            if state in ("COMPLETED", "FAILED", "SUBMISSION_FAILED"):
                return state
            self._sleep(10)
        raise MaintenanceError(f"{name} did not finish within {s.timeout_seconds}s")
