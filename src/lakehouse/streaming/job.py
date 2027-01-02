"""The Flink job behind every stream: Kafka -> ``bronze.sql``, ``silver.sql`` -> Iceberg, bad records -> dead letters.

One read of Kafka feeds all of them, in one job with one set of checkpoints. The table commits are separate, so bronze
and silver can be a moment apart.

Runs only in the Flink image (docker/flink): ``python job.py --stream /opt/streams/<name>``.
"""

import argparse
import json
import logging
import os
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict
from pyflink.common import Row
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import DataTypes, ExplainDetail, StreamTableEnvironment
from pyflink.table.udf import ScalarFunction, udf

from lakehouse.models.avro import columns
from lakehouse.models.stream import (
    DEDUPLICATED_VIEW,
    EVENTS_VIEW,
    LINEAGE_COLUMNS,
    MODEL_FILE,
    SILVER_FILE,
    Deduplicate,
    StreamSpec,
)
from lakehouse.streaming import operator_ids
from lakehouse.streaming.avro import Decoder, UndecodableRecordError
from lakehouse.streaming.connection import KafkaConnection
from lakehouse.streaming.registry_client import SchemaRegistry

log = logging.getLogger(__name__)

CATALOG = "lh"


class JobSettings(BaseModel):
    """Registry, catalog and storage endpoints, from the environment."""

    model_config = ConfigDict(frozen=True)

    SCHEMA_REGISTRY_URL: str
    CATALOG_URI: str
    CATALOG_CREDENTIAL: str
    CATALOG_SCOPE: str
    AWS_REGION: str
    S3_ENDPOINT: str | None = None  # only S3-compatible stores; AWS needs none

    @classmethod
    def from_env(cls) -> "JobSettings":
        """Read and validate the environment."""
        return cls.model_validate(dict(os.environ))


class DecodeAvro(ScalarFunction):
    """Decodes one value to a row; NULL for an unreadable record, which the job sends to the dead-letter topic.

    A registry failure is raised instead: the job restarts from its checkpoint and reads the record again.
    """

    def __init__(self, registry_url: str, schema: dict[str, Any]) -> None:
        """Remember what to decode; the registry client is created on the worker."""
        self._registry_url = registry_url
        self._schema = schema
        self._names = [name for name, _ in columns(schema)]
        self._decoder: Decoder | None = None

    def eval(self, value: bytes) -> Row | None:
        """Decode `value`."""
        if self._decoder is None:
            self._decoder = Decoder(SchemaRegistry(self._registry_url).fetch, self._schema)
        try:
            record = self._decoder.decode(value or b"")
        except UndecodableRecordError:
            return None
        return Row(*(record[name] for name in self._names))


def _data_type(name: str) -> Any:
    return getattr(DataTypes, name)()


def _with(options: dict[str, str]) -> str:
    return ", ".join("'{}'='{}'".format(key, value.replace("'", "''")) for key, value in options.items())


def _described(table_env: StreamTableEnvironment, name: str) -> dict[str, str]:
    """Column names and types of a table or view."""
    with table_env.execute_sql(f"DESCRIBE {name}").collect() as rows:
        return {str(row[0]): str(row[1]) for row in rows}


def _ensure_sink(table_env: StreamTableEnvironment, sink: str, wanted: dict[str, str]) -> None:
    """Create the sink table, or add the columns it lacks. Columns are never dropped or retyped."""
    table_env.execute_sql(f"""
        CREATE TABLE IF NOT EXISTS {sink} ({", ".join(f"`{name}` {kind}" for name, kind in wanted.items())})
        WITH ('format-version'='2', 'lakehouse.maintenance.class'='streaming',
              'write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20')
    """)
    existing = _described(table_env, sink)
    if missing := {name: kind for name, kind in wanted.items() if name not in existing}:
        log.info("adding columns to %s: %s", sink, ", ".join(missing))
        added = ", ".join(f"`{name}` {kind}" for name, kind in missing.items())
        table_env.execute_sql(f"ALTER TABLE {sink} ADD ({added})")


def _create_rows(table_env: StreamTableEnvironment, model: Path, deduplicates: bool) -> str:
    """Create the view of a model's rows, and refuse a model the job could not run.

    Args:
        table_env: Where the views the model reads are defined.
        model: File with one ``SELECT``.
        deduplicates: Whether the job de-duplicates.

    Returns:
        The view's name.

    Raises:
        UnstableOperatorError: If the model needs an operator that may keep state.
    """
    view = f"{model.stem}_rows"
    table_env.execute_sql(f"CREATE TEMPORARY VIEW {view} AS {model.read_text(encoding='utf-8').strip().rstrip(';')}")
    plan = table_env.explain_sql(f"SELECT * FROM {view}", ExplainDetail.JSON_EXECUTION_PLAN)
    operator_ids.refuse_unknown(plan, deduplicates)
    return view


def _insert(table_env: StreamTableEnvironment, table: str, view: str) -> str:
    """Make a table ready for a model's rows.

    Args:
        table_env: Where the view is defined.
        table: ``<namespace>.<table>``. Its namespace is created with the catalog (polaris-init); the job's access level
            may not create one.
        view: The model's rows. The table takes its columns from it, so a stream needs no DDL.

    Returns:
        The ``INSERT`` statement.
    """
    wanted = _described(table_env, view)
    _ensure_sink(table_env, f"{CATALOG}.{table}", wanted)
    # By name, because an added column is last in the table wherever the model has it.
    names = ", ".join(f"`{name}`" for name in wanted)
    return f"INSERT INTO {CATALOG}.{table} ({names}) SELECT {names} FROM {view}"


def _create_deduplicated(table_env: StreamTableEnvironment, rule: Deduplicate, names: str) -> None:
    """Create the view of events without repeats.

    Flink plans exactly this query as "keep the first row": it remembers only that a key was seen, and never has to
    correct a row it already wrote, so silver stays append-only. The TTL counts from the first arrival of a key and
    repeats do not extend it. It is the only state in the query, so the job-wide setting applies to nothing else.
    """
    table_env.get_config().set("table.exec.state.ttl", f"{rule.window_minutes} min")
    key = ", ".join(f"`{name}`" for name in rule.key)
    table_env.execute_sql(f"""
        CREATE TEMPORARY VIEW {DEDUPLICATED_VIEW} AS SELECT {names} FROM (
          SELECT *, ROW_NUMBER() OVER (PARTITION BY {key} ORDER BY _arrived ASC) AS _delivery FROM arrivals)
        WHERE _delivery = 1
    """)


def run(stream_dir: Path, settings: JobSettings, connection: KafkaConnection) -> None:
    """Create the tables if needed and submit the job.

    Args:
        stream_dir: The stream's directory.
        settings: Catalog, registry and storage endpoints.
        connection: Kafka broker and credentials.
    """
    spec = StreamSpec.from_file(stream_dir / "stream.yaml")
    schema = json.loads((stream_dir / spec.source.schema_file).read_text(encoding="utf-8"))
    fields = columns(schema)

    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(spec.checkpoint_seconds * 1000)
    table_env = StreamTableEnvironment.create(env)
    decoded = DataTypes.ROW([DataTypes.FIELD(name, _data_type(kind)) for name, kind in fields])
    decoder = DecodeAvro(settings.SCHEMA_REGISTRY_URL, schema)
    table_env.create_temporary_system_function("decode_avro", udf(decoder, result_type=decoded))

    catalog = {
        "type": "iceberg",
        "catalog-type": "rest",
        "uri": settings.CATALOG_URI,
        "warehouse": "lakehouse",
        "credential": settings.CATALOG_CREDENTIAL,
        "scope": settings.CATALOG_SCOPE,
        "io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "client.region": settings.AWS_REGION,
    }
    if settings.S3_ENDPOINT:
        catalog |= {"s3.endpoint": settings.S3_ENDPOINT, "s3.path-style-access": "true"}
    table_env.execute_sql(f"CREATE CATALOG {CATALOG} WITH ({_with(catalog)})")
    kafka = _with({"connector": "kafka", "format": "raw", **connection.flink_options()})
    # Offsets are committed to the group at each checkpoint, so a job recreated without its Flink state carries on where
    # it stopped instead of writing the whole topic again. Restarts within a job use the checkpoint itself.
    table_env.execute_sql(f"""
        CREATE TEMPORARY TABLE source (
          val BYTES,
          kafka_topic STRING METADATA FROM 'topic' VIRTUAL,
          kafka_partition INT METADATA FROM 'partition' VIRTUAL,
          kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL,
          arrived AS PROCTIME())
        WITH ({kafka}, 'topic'='{spec.source.topic}', 'properties.group.id'='flink-{spec.job_name}',
              'scan.startup.mode'='group-offsets', 'properties.auto.offset.reset'='earliest')
    """)
    table_env.execute_sql(
        f"CREATE TEMPORARY TABLE dead_letters (val BYTES) WITH ({kafka}, 'topic'='{spec.source.dead_letter_topic}')"
    )
    table_env.execute_sql("CREATE TEMPORARY VIEW parsed AS SELECT decode_avro(val) AS e, * FROM source")
    selected = ", ".join(f"e.`{name}` AS `{name}`" for name, _ in fields)
    table_env.execute_sql(
        f"CREATE TEMPORARY VIEW arrivals AS SELECT {selected}, kafka_topic AS _kafka_topic, "
        "kafka_partition AS _kafka_partition, kafka_offset AS _kafka_offset, CURRENT_TIMESTAMP AS _ingested_at, "
        "arrived AS _arrived FROM parsed WHERE e IS NOT NULL"
    )
    names = ", ".join(f"`{name}`" for name in (*(name for name, _ in fields), *LINEAGE_COLUMNS))
    table_env.execute_sql(f"CREATE TEMPORARY VIEW {EVENTS_VIEW} AS SELECT {names} FROM arrivals")
    deduplicate = spec.silver.deduplicate if spec.silver else None
    if deduplicate:
        _create_deduplicated(table_env, deduplicate, names)

    models = {spec.sink.table: MODEL_FILE} | ({spec.silver.table: SILVER_FILE} if spec.silver else {})
    # Every model is checked before the first table is touched: the job may not drop a table, or a column, it got wrong.
    rows = {table: _create_rows(table_env, stream_dir / file, bool(deduplicate)) for table, file in models.items()}
    statements = table_env.create_statement_set()
    for table, view in rows.items():
        statements.add_insert_sql(_insert(table_env, table, view))
    statements.add_insert_sql("INSERT INTO dead_letters SELECT val FROM parsed WHERE e IS NULL")
    # Planned into the DataStream environment instead of executed directly, because only there can operators get IDs.
    # PyFlink has no public way to reach them (`_j_stream_execution_environment`): check this when Flink is upgraded.
    statements.attach_as_datastream()
    planned = env._j_stream_execution_environment.getTransformations()
    uids = operator_ids.assign(planned, CATALOG, deduplicate.key if deduplicate else ())
    log.info("operator IDs: %s", ", ".join(sorted(uids)))
    env.execute_async(spec.job_name)
    log.info("submitted stream %s into %s", spec.name, ", ".join(spec.tables))


def main(argv: Sequence[str] | None = None) -> None:
    """Entry point."""
    parser = argparse.ArgumentParser(description="Run one stream.")
    parser.add_argument("--stream", type=Path, required=True, help="directory with stream.yaml")
    args = parser.parse_args(argv)
    logging.basicConfig(format="%(levelname)s %(name)s %(message)s")
    log.setLevel(logging.INFO)  # only this file: other libraries could log connection settings
    run(args.stream, JobSettings.from_env(), KafkaConnection.from_env())


if __name__ == "__main__":
    main()
