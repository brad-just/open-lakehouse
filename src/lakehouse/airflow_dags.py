"""Parts shared by the DAG factories in ``dags/``. Imports Airflow, so it is only usable in the Airflow image."""

from datetime import datetime

from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import DAG, dag, task
from kubernetes.client import models as k8s

from lakehouse.settings import DbtPodSettings

CHECKOUT = "/git/repo"  # git-sync --root=/git --link=repo
AUTH_SECRET = "lakehouse-pipeline-auth"  # optional Secret with credentials, see docs/authentication.md  # noqa: S105
START_DATE = datetime(2024, 1, 1)


def dbt_build(name: str, select: str, settings: DbtPodSettings) -> KubernetesPodOperator:
    """The task that runs ``dbt build`` in its own pod.

    Connection settings come from the environment (``dbt/profiles.yml``); optional credentials come from the
    ``lakehouse-pipeline-auth`` Secret.

    Args:
        name: Pipeline or stream whose models are built.
        select: dbt node selector.
        settings: How to launch the pod.

    Returns:
        The operator.
    """
    return KubernetesPodOperator(
        task_id="dbt_build",
        name=f"dbt-{name.replace('_', '-')}",
        namespace=settings.namespace,
        image=settings.image,
        image_pull_policy=settings.image_pull_policy,
        cmds=["dbt"],
        arguments=["build", "--select", select, "--fail-fast"],
        env_vars=[
            k8s.V1EnvVar(name="DBT_PROFILES_DIR", value=f"{CHECKOUT}/dbt"),
            k8s.V1EnvVar(name="DBT_PROJECT_DIR", value=f"{CHECKOUT}/dbt"),
        ],
        env_from=[k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name=AUTH_SECRET, optional=True))],
        init_containers=[
            k8s.V1Container(
                name="git-sync",
                image=settings.git_sync_image,
                args=[
                    *("--repo", settings.git_sync_repo, "--ref", settings.git_sync_ref),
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


def invalid_dag(dag_id: str, source: str, error: Exception, tag: str) -> DAG:
    """A DAG whose only task fails with the reason a definition is invalid.

    Args:
        dag_id: ID the DAG would have had.
        source: File that is broken.
        error: The validation error.
        tag: Airflow tag.

    Returns:
        The DAG ``<dag_id>_INVALID``.
    """
    message = f"{type(error).__name__}: {error}"

    @dag(dag_id=f"{dag_id}_INVALID", schedule=None, start_date=START_DATE, catchup=False, tags=[tag, "invalid"])
    def broken() -> None:
        @task
        def explain() -> None:
            """Fail with the validation message."""
            raise RuntimeError(f"{source} is invalid: {message}")

        explain()

    return broken()
