"""DAG factory: one Airflow DAG per ``pipelines/<name>/pipeline.yaml`` (unlimited, defined entirely in code).

    pipeline_<name>:  airbyte_sync -> dbt_build

- ``airbyte_sync`` runs the Airbyte connection ``<name>`` (registered by ``terraform/ingestion``) into
  ``iceberg.bronze.<name>_*``.
- ``dbt_build`` runs ``dbt build --select tag:<name>`` (or ``dbt.select`` from the pipeline) in a dedicated dbt pod.
  An init container (git-sync, one-time) checks this repo out into the pod, so a model change is a git push.

Invalid definitions become a failing ``pipeline_<name>_INVALID`` DAG instead of breaking the scheduler.
"""

import logging
import sys
from datetime import datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
# git-sync checks out the whole repository, so the shared `lakehouse` package sits next to dags/.
sys.path.insert(0, str(REPO_ROOT / "src"))

from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator  # noqa: E402
from airflow.sdk import DAG, dag, task  # noqa: E402
from kubernetes.client import models as k8s  # noqa: E402

from lakehouse.airbyte import AirbyteClient  # noqa: E402
from lakehouse.models import PipelineSpec  # noqa: E402
from lakehouse.settings import AirbyteSettings, DbtPodSettings  # noqa: E402

log = logging.getLogger(__name__)

CHECKOUT = "/git/repo"  # git-sync --root=/git --link=repo
AUTH_SECRET = "lakehouse-pipeline-auth"  # optional Secret with credentials, see docs/authentication.md  # noqa: S105
START_DATE = datetime(2024, 1, 1)


class PipelineDagFactory:
    """Builds the Airflow DAG for each pipeline definition."""

    def __init__(self, pipelines_dir: Path, dbt: DbtPodSettings) -> None:
        """Create the factory.

        Args:
            pipelines_dir: Directory containing ``<name>/pipeline.yaml`` files.
            dbt: How to launch the dbt pod.
        """
        self._dir = pipelines_dir
        self._dbt = dbt

    def dbt_task(self, spec: PipelineSpec) -> KubernetesPodOperator:
        """The task that runs ``dbt build`` for a pipeline in its own pod.

        Connection settings come from the environment (``dbt/profiles.yml``); optional credentials come from the
        ``lakehouse-pipeline-auth`` Secret.

        Args:
            spec: The pipeline.

        Returns:
            The operator.
        """
        d = self._dbt
        return KubernetesPodOperator(
            task_id="dbt_build",
            name=f"dbt-{spec.name.replace('_', '-')}",
            namespace=d.namespace,
            image=d.image,
            image_pull_policy=d.image_pull_policy,
            cmds=["dbt"],
            arguments=["build", "--select", spec.dbt_select, "--fail-fast"],
            env_vars=[
                k8s.V1EnvVar(name="DBT_PROFILES_DIR", value=f"{CHECKOUT}/dbt"),
                k8s.V1EnvVar(name="DBT_PROJECT_DIR", value=f"{CHECKOUT}/dbt"),
            ],
            env_from=[k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name=AUTH_SECRET, optional=True))],
            init_containers=[
                k8s.V1Container(
                    name="git-sync",
                    image=d.git_sync_image,
                    args=[
                        *("--repo", d.git_sync_repo, "--ref", d.git_sync_ref),
                        *("--root", "/git", "--link", "repo", "--depth", "1", "--one-time"),
                    ],
                    volume_mounts=[k8s.V1VolumeMount(name="repo", mount_path="/git")],
                )
            ],
            volumes=[k8s.V1Volume(name="repo", empty_dir=k8s.V1EmptyDirVolumeSource())],
            volume_mounts=[k8s.V1VolumeMount(name="repo", mount_path="/git", read_only=True)],
            security_context=k8s.V1PodSecurityContext(fs_group=65533),
            get_logs=True,
            on_finish_action="delete_pod",
            startup_timeout_seconds=300,
        )

    def build(self, spec: PipelineSpec) -> DAG:
        """Build the DAG for a validated pipeline.

        Args:
            spec: The pipeline.

        Returns:
            The DAG ``pipeline_<name>``.
        """
        name = spec.name

        @dag(
            dag_id=f"pipeline_{name}",
            description=spec.description,
            schedule=spec.schedule,
            start_date=START_DATE,
            catchup=False,
            max_active_runs=1,
            tags=["pipeline", *spec.tags],
            default_args={"retries": 1},
        )
        def pipeline() -> None:
            @task
            def airbyte_sync() -> None:
                """Run the pipeline's Airbyte connection."""
                AirbyteClient.from_settings(AirbyteSettings.from_env()).sync(name)

            airbyte_sync() >> self.dbt_task(spec)

        return pipeline()

    def invalid(self, name: str, error: Exception) -> DAG:
        """A DAG whose only task fails with the reason a definition is invalid.

        Args:
            name: Directory name of the broken pipeline.
            error: The validation error.

        Returns:
            The DAG ``pipeline_<name>_INVALID``.
        """
        message = f"{type(error).__name__}: {error}"

        @dag(
            dag_id=f"pipeline_{name}_INVALID",
            schedule=None,
            start_date=START_DATE,
            catchup=False,
            tags=["pipeline", "invalid"],
        )
        def broken() -> None:
            @task
            def explain() -> None:
                """Fail with the validation message."""
                raise RuntimeError(f"pipelines/{name}/pipeline.yaml is invalid: {message}")

            explain()

        return broken()

    def build_all(self) -> dict[str, DAG]:
        """Build a DAG for every pipeline directory.

        Returns:
            DAGs keyed by a module-level attribute name (Airflow discovers DAGs in module globals).
        """
        dags: dict[str, DAG] = {}
        for path in sorted(self._dir.glob("*/pipeline.yaml")):
            try:
                dags[f"pipeline_{path.parent.name}"] = self.build(PipelineSpec.from_file(path))
            except Exception as error:  # noqa: BLE001 - any bad definition must not hide the others
                log.exception("invalid pipeline %s", path)
                dags[f"pipeline_{path.parent.name}_invalid"] = self.invalid(path.parent.name, error)
        return dags


globals().update(PipelineDagFactory(REPO_ROOT / "pipelines", DbtPodSettings.from_env()).build_all())
