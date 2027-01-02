"""DAG factory: one Airflow DAG per ``streaming/<name>/stream.yaml`` that declares ``dbt``.

    stream_<name>:  dbt_build

Flink writes the stream's bronze and silver tables continuously; this builds the dbt models on top of them (gold) on the
schedule in the stream's definition. The DAG exists wherever Airflow runs, and like every new DAG it starts paused:
unpause it once the stream has run, because its models need the silver table.

Invalid definitions become a failing ``stream_<name>_INVALID`` DAG instead of breaking the scheduler.
"""

import logging
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
# git-sync checks out the whole repository, so the shared `lakehouse` package sits next to dags/.
sys.path.insert(0, str(REPO_ROOT / "src"))

from airflow.sdk import DAG, dag  # noqa: E402

from lakehouse.airflow_dags import START_DATE, dbt_build, invalid_dag  # noqa: E402
from lakehouse.models import StreamSpec  # noqa: E402
from lakehouse.settings import DbtPodSettings  # noqa: E402

log = logging.getLogger(__name__)


def build(spec: StreamSpec, schedule: str, settings: DbtPodSettings) -> DAG:
    """Build the DAG for a validated stream.

    Args:
        spec: The stream.
        schedule: Cron expression or preset.
        settings: How to launch the dbt pod.

    Returns:
        The DAG ``stream_<name>``.
    """

    @dag(
        dag_id=f"stream_{spec.name}",
        description=spec.description,
        schedule=schedule,
        start_date=START_DATE,
        catchup=False,
        max_active_runs=1,
        tags=["stream"],
        default_args={"retries": 1},
    )
    def stream() -> None:
        dbt_build(spec.name, spec.dbt_select, settings)

    return stream()


def build_all(streams: Path, settings: DbtPodSettings) -> dict[str, DAG]:
    """Build a DAG for every stream with dbt models.

    Args:
        streams: Directory containing ``<name>/stream.yaml`` files.
        settings: How to launch the dbt pod.

    Returns:
        DAGs keyed by a module-level attribute name (Airflow discovers DAGs in module globals).
    """
    dags: dict[str, DAG] = {}
    for path in sorted(streams.glob("*/stream.yaml")):
        name = f"stream_{path.parent.name}"
        try:
            spec = StreamSpec.from_file(path)
            if spec.dbt:
                dags[name] = build(spec, spec.dbt.schedule, settings)
        except Exception as error:  # noqa: BLE001 - any bad definition must not hide the others
            log.exception("invalid stream %s", path)
            dags[f"{name}_invalid"] = invalid_dag(name, f"streaming/{path.parent.name}/stream.yaml", error, "stream")
    return dags


globals().update(build_all(REPO_ROOT / "streaming", DbtPodSettings.from_env()))
