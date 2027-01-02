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
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
# git-sync checks out the whole repository, so the shared `lakehouse` package sits next to dags/.
sys.path.insert(0, str(REPO_ROOT / "src"))

from airflow.sdk import DAG, dag, task  # noqa: E402

from lakehouse.airbyte import AirbyteClient  # noqa: E402
from lakehouse.airflow_dags import START_DATE, dbt_build, invalid_dag  # noqa: E402
from lakehouse.models import PipelineSpec  # noqa: E402
from lakehouse.settings import AirbyteSettings, DbtPodSettings  # noqa: E402

log = logging.getLogger(__name__)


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

            airbyte_sync() >> dbt_build(name, spec.dbt_select, self._dbt)

        return pipeline()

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
                dags[f"pipeline_{path.parent.name}_invalid"] = invalid_dag(
                    f"pipeline_{path.parent.name}", f"pipelines/{path.parent.name}/pipeline.yaml", error, "pipeline"
                )
        return dags


globals().update(PipelineDagFactory(REPO_ROOT / "pipelines", DbtPodSettings.from_env()).build_all())
