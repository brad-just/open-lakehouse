"""DAG factory: one Airflow DAG per pipelines/<name>/pipeline.yaml (unlimited, defined entirely in code).

    pipeline_<name>:  airbyte_sync -> ensure_schemas -> silver_<file>... -> gold_<file>... -> checks

- airbyte_sync   runs the Airbyte connection `<name>` (registered by terraform/ingestion) into iceberg.bronze.<name>_*
- silver / gold  every .sql file is a single SELECT, materialised as `CREATE OR REPLACE TABLE iceberg.<layer>.<stem> AS ...`
                 in name order (silver layer first, then gold)
- checks         row-count assertions from pipeline.yaml

Add a pipeline by adding a directory; nothing here changes. Invalid definitions show up as DAG import errors, not
as a broken scheduler. See docs/pipelines.md.
"""
import re
from datetime import datetime
from pathlib import Path

import yaml
from airflow.sdk import dag, task

from lakehouse_dags import airbyte, trino

# git-sync checks the whole repo out next to dags/, so pipelines/ is a sibling of this folder.
PIPELINES_DIR = Path(__file__).resolve().parents[1] / "pipelines"
LAYERS = ("silver", "gold")
IDENT = re.compile(r"^[a-z][a-z0-9_]*$")


def _sql_files(root: Path, layer: str):
    return sorted((root / layer).glob("*.sql"))


def _sql_task(layer: str, path: Path):
    stem = path.stem
    # Strip a numeric ordering prefix: 01_users.sql -> table `users`.
    table = re.sub(r"^\d+_", "", stem)
    if not IDENT.match(table):
        raise ValueError(f"{path}: table name {table!r} must match {IDENT.pattern}")

    @task(task_id=f"{layer}_{table}")
    def build():
        select = path.read_text().strip().rstrip(";")
        trino.run(f"CREATE OR REPLACE TABLE iceberg.{layer}.{table} AS\n{select}")
        print(f"built iceberg.{layer}.{table}")

    return build()


def build_dag(root: Path):
    spec = yaml.safe_load((root / "pipeline.yaml").read_text())
    name = spec["name"]
    if root.name != name:
        raise ValueError(f"{root}: directory name must equal pipeline name {name!r}")

    @dag(dag_id=f"pipeline_{name}", description=spec.get("description"), schedule=spec.get("schedule"),
         start_date=datetime(2024, 1, 1), catchup=False, max_active_runs=1,
         tags=["pipeline", *spec.get("tags", [])], default_args={"retries": 1})
    def pipeline():
        @task
        def airbyte_sync():
            airbyte.sync(name)

        @task
        def ensure_schemas():
            for layer in ("bronze", *LAYERS):
                trino.run(f"CREATE SCHEMA IF NOT EXISTS iceberg.{layer}")

        @task
        def checks():
            for c in spec.get("checks", []):
                n = int(trino.run(f"SELECT count(*) FROM iceberg.{c['table']}")[0][0])
                if n < c.get("min_rows", 0):
                    raise AssertionError(f"check failed: {c['table']} has {n} rows, expected >= {c['min_rows']}")
                print(f"check ok: {c['table']} has {n} rows")

        prev = ensure_schemas()
        prev = airbyte_sync() >> prev       # bronze first: schemas are created after the sync lands the raw tables
        for layer in LAYERS:
            for f in _sql_files(root, layer):
                t = _sql_task(layer, f)
                prev >> t
                prev = t
        prev >> checks()

    return pipeline()


def invalid_dag(root: Path, err: Exception):
    """A broken definition must not hide the other pipelines: expose it as a DAG whose only task fails with the reason."""
    msg = f"{type(err).__name__}: {err}"

    @dag(dag_id=f"pipeline_{root.name}_INVALID", schedule=None, start_date=datetime(2024, 1, 1), catchup=False,
         tags=["pipeline", "invalid"])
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
