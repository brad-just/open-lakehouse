"""Iceberg table maintenance DAGs (``docs/maintenance.md``): ``maintenance_hourly``, ``_daily`` and ``_weekly``.

Each run submits one Spark job that lists the catalog and maintains every table the mode applies to. ``weekly`` only
lists orphan files; deleting them is a deliberate change here.
"""

import sys
from datetime import datetime, timedelta
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
# git-sync checks out the whole repository, so the shared `lakehouse` package sits next to dags/.
sys.path.insert(0, str(REPO_ROOT / "src"))

from airflow.sdk import DAG, dag, task  # noqa: E402

from lakehouse.maintenance.launcher import LauncherSettings, MaintenanceLauncher  # noqa: E402

# Daily and weekly run in the small hours, away from the pipelines scheduled at midnight.
SCHEDULES = {"hourly": "15 * * * *", "daily": "0 3 * * *", "weekly": "0 4 * * 0"}


def run_maintenance(mode: str) -> None:
    """Submit the Spark job from inside the cluster and wait for it.

    Args:
        mode: ``hourly``, ``daily`` or ``weekly``.
    """
    from kubernetes import client, config

    config.load_incluster_config()
    core = client.CoreV1Api()
    launcher = MaintenanceLauncher(
        client.CustomObjectsApi(),
        lambda pod, namespace: str(core.read_namespaced_pod_log(pod, namespace)),
        LauncherSettings.from_env(),
        REPO_ROOT,
    )
    launcher.run(mode)


def build(mode: str, schedule: str) -> DAG:
    """Build the DAG for one mode.

    Args:
        mode: Maintenance mode.
        schedule: Cron expression.

    Returns:
        The DAG ``maintenance_<mode>``.
    """

    @dag(
        dag_id=f"maintenance_{mode}",
        schedule=schedule,
        start_date=datetime(2024, 1, 1),
        catchup=False,
        max_active_runs=1,
        tags=["maintenance"],
        # Runs missed while the platform was down start before its services are ready; every step is safe to repeat.
        default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    )
    def maintenance() -> None:
        @task
        def maintain() -> None:
            """Run the Spark maintenance job."""
            run_maintenance(mode)

        maintain()

    return maintenance()


globals().update({f"maintenance_{mode}": build(mode, schedule) for mode, schedule in SCHEDULES.items()})
