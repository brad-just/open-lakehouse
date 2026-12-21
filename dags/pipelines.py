"""DAG factory: one Airflow DAG per pipelines/<name>/pipeline.yaml (unlimited, defined entirely in code).

    pipeline_<name>:  airbyte_sync -> dbt_build

- airbyte_sync  runs the Airbyte connection `<name>` (registered by terraform/ingestion) into iceberg.bronze.<name>_*
- dbt_build     `dbt build --select tag:<name>` (or `dbt.select` from pipeline.yaml): silver + gold models and their tests,
                in a dedicated dbt pod. An init container (git-sync, one-time) checks out this repo into the pod, so a model
                change is a git push: no image rebuild. See dbt/ and docs/pipelines.md.

Add a pipeline by adding a directory; nothing here changes. Invalid definitions show up as a failing
`pipeline_<name>_INVALID` DAG, not as a broken scheduler.
"""

import os
from datetime import datetime
from pathlib import Path

import yaml
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import dag, task
from kubernetes.client import models as k8s

from lakehouse_dags import airbyte

# git-sync checks the whole repo out next to dags/, so pipelines/ is a sibling of this folder.
PIPELINES_DIR = Path(__file__).resolve().parents[1] / "pipelines"

# Set from the profile by components/airflow/values.yaml.gotmpl.
DBT_IMAGE = os.environ.get("DBT_IMAGE", "open-lakehouse/dbt:dev")
DBT_IMAGE_PULL_POLICY = os.environ.get("DBT_IMAGE_PULL_POLICY", "IfNotPresent")
GIT_SYNC_IMAGE = os.environ.get("GIT_SYNC_IMAGE", "registry.k8s.io/git-sync/git-sync:v4.4.2")
GIT_SYNC_REPO = os.environ.get("GIT_SYNC_REPO", "https://github.com/brad-just/open-lakehouse.git")
GIT_SYNC_REF = os.environ.get("GIT_SYNC_REF", "main")
NAMESPACE = os.environ.get("DBT_NAMESPACE", "airflow")
CHECKOUT = "/git/repo"  # git-sync --root=/git --link=repo


def dbt_task(name: str, select: str):
    """Run `dbt build` in its own pod. Connection settings come from env (dbt/profiles.yml); optional credentials come
    from the `lakehouse-pipeline-auth` Secret (TRINO_METHOD, TRINO_USER, TRINO_PASSWORD / TRINO_JWT)."""
    return KubernetesPodOperator(
        task_id="dbt_build",
        name=f"dbt-{name.replace('_', '-')}",
        namespace=NAMESPACE,
        image=DBT_IMAGE,
        image_pull_policy=DBT_IMAGE_PULL_POLICY,
        cmds=["dbt"],
        arguments=["build", "--select", select, "--fail-fast"],
        env_vars=[
            k8s.V1EnvVar(name="DBT_PROFILES_DIR", value=f"{CHECKOUT}/dbt"),
            k8s.V1EnvVar(name="DBT_PROJECT_DIR", value=f"{CHECKOUT}/dbt"),
        ],
        env_from=[k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name="lakehouse-pipeline-auth", optional=True))],
        init_containers=[
            k8s.V1Container(
                name="git-sync",
                image=GIT_SYNC_IMAGE,
                args=[
                    "--repo",
                    GIT_SYNC_REPO,
                    "--ref",
                    GIT_SYNC_REF,
                    "--root",
                    "/git",
                    "--link",
                    "repo",
                    "--depth",
                    "1",
                    "--one-time",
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


def build_dag(root: Path):
    spec = yaml.safe_load((root / "pipeline.yaml").read_text())
    name = spec["name"]
    if root.name != name:
        raise ValueError(f"{root}: directory name must equal pipeline name {name!r}")
    select = (spec.get("dbt") or {}).get("select", f"tag:{name}")

    @dag(
        dag_id=f"pipeline_{name}",
        description=spec.get("description"),
        schedule=spec.get("schedule"),
        start_date=datetime(2024, 1, 1),
        catchup=False,
        max_active_runs=1,
        tags=["pipeline", *spec.get("tags", [])],
        default_args={"retries": 1},
    )
    def pipeline():
        @task
        def airbyte_sync():
            airbyte.sync(name)

        airbyte_sync() >> dbt_task(name, select)

    return pipeline()


def invalid_dag(root: Path, err: Exception):
    """A broken definition must not hide the other pipelines: expose it as a DAG whose only task fails with the reason."""
    msg = f"{type(err).__name__}: {err}"

    @dag(
        dag_id=f"pipeline_{root.name}_INVALID",
        schedule=None,
        start_date=datetime(2024, 1, 1),
        catchup=False,
        tags=["pipeline", "invalid"],
    )
    def broken():
        @task
        def explain():
            raise RuntimeError(f"pipelines/{root.name}/pipeline.yaml is invalid: {msg}")

        explain()

    return broken()


if PIPELINES_DIR.is_dir():
    for d in sorted(p.parent for p in PIPELINES_DIR.glob("*/pipeline.yaml")):
        try:
            globals()[f"pipeline_{d.name}"] = build_dag(d)
        except Exception as e:  # noqa: BLE001
            globals()[f"pipeline_{d.name}_invalid"] = invalid_dag(d, e)
