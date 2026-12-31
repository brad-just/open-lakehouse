"""The Flink job behind every stream: Kafka -> the stream's ``bronze.sql`` -> Iceberg, bad records -> dead letters.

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
from pyflink.table import DataTypes, StreamTableEnvironment
from pyflink.table.udf import ScalarFunction, udf

from lakehouse.models.stream import MODEL_FILE, StreamSpec
from lakehouse.streaming.avro import Decoder, columns
from lakehouse.streaming.connection import KafkaConnection
from lakehouse.streaming.registry_client import SchemaRegistry

log = logging.getLogger(__name__)


class JobSettings(BaseModel):
    """Registry, catalog and storage endpoints, from the environment."""

    model_config = ConfigDict(frozen=True)

    SCHEMA_REGISTRY_URL: str
    CATALOG_URI: str
    CATALOG_CREDENTIAL: str
    CATALOG_SCOPE: str
    S3_ENDPOINT: str

    @classmethod
    def from_env(cls) -> "JobSettings":
        """Read and validate the environment."""
        return cls.model_validate(dict(os.environ))


class DecodeAvro(ScalarFunction):
    """Decodes one value to a row; NULL for anything unreadable, which the job sends to the dead-letter topic."""

    def __init__(self, registry_url: str, names: list[str]) -> None:
        """Remember what to decode; the registry client is created on the worker."""
        self._registry_url = registry_url
        self._names = names
        self._decoder: Decoder | None = None

    def eval(self, value: bytes) -> Row | None:
        """Decode `value`."""
        if self._decoder is None:
            self._decoder = Decoder(SchemaRegistry(self._registry_url).fetch)
        try:
            record = self._decoder.decode(value or b"")
            return Row(*(record[name] for name in self._names))
        except Exception:  # noqa: BLE001 - every unreadable record is a dead letter
            return None


def _data_type(name: str) -> Any:
    return getattr(DataTypes, name)()


def _with(options: dict[str, str]) -> str:
    return ", ".join("'{}'='{}'".format(key, value.replace("'", "''")) for key, value in options.items())


def run(stream_dir: Path, settings: JobSettings, connection: KafkaConnection) -> None:
    """Create the sink table if needed and submit the job.

    Args:
        stream_dir: The stream's directory.
        settings: Catalog, registry and storage endpoints.
        connection: Kafka broker and credentials.
    """
    spec = StreamSpec.from_file(stream_dir / "stream.yaml")
    fields = columns(json.loads((stream_dir / spec.source.schema_file).read_text(encoding="utf-8")))
    model = (stream_dir / MODEL_FILE).read_text(encoding="utf-8").strip().rstrip(";")

    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(spec.checkpoint_seconds * 1000)
    table_env = StreamTableEnvironment.create(env)
    decoded = DataTypes.ROW([DataTypes.FIELD(name, _data_type(kind)) for name, kind in fields])
    decoder = DecodeAvro(settings.SCHEMA_REGISTRY_URL, [name for name, _ in fields])
    table_env.create_temporary_system_function("decode_avro", udf(decoder, result_type=decoded))

    table_env.execute_sql(f"""
        CREATE CATALOG lh WITH (
          'type'='iceberg', 'catalog-type'='rest', 'uri'='{settings.CATALOG_URI}', 'warehouse'='lakehouse',
          'credential'='{settings.CATALOG_CREDENTIAL}', 'scope'='{settings.CATALOG_SCOPE}',
          'io-impl'='org.apache.iceberg.aws.s3.S3FileIO', 'client.region'='us-east-1',
          's3.endpoint'='{settings.S3_ENDPOINT}', 's3.path-style-access'='true')
    """)
    kafka = _with({"connector": "kafka", "format": "raw", **connection.flink_options()})
    # Offsets are committed to the group at each checkpoint, so a job recreated without its Flink state carries on where
    # it stopped instead of writing the whole topic again. Restarts within a job use the checkpoint itself.
    table_env.execute_sql(f"""
        CREATE TEMPORARY TABLE source (
          val BYTES,
          kafka_partition INT METADATA FROM 'partition' VIRTUAL,
          kafka_offset BIGINT METADATA FROM 'offset' VIRTUAL)
        WITH ({kafka}, 'topic'='{spec.source.topic}', 'properties.group.id'='flink-{spec.job_name}',
              'scan.startup.mode'='group-offsets', 'properties.auto.offset.reset'='earliest')
    """)
    table_env.execute_sql(
        f"CREATE TEMPORARY TABLE dead_letters (val BYTES) WITH ({kafka}, 'topic'='{spec.source.dead_letter_topic}')"
    )
    table_env.execute_sql("CREATE TEMPORARY VIEW parsed AS SELECT decode_avro(val) AS e, * FROM source")
    selected = ", ".join(f"e.`{name}` AS `{name}`" for name, _ in fields)
    table_env.execute_sql(
        f"CREATE TEMPORARY VIEW events AS SELECT {selected}, kafka_partition AS _kafka_partition, "
        "kafka_offset AS _kafka_offset FROM parsed WHERE e IS NOT NULL"
    )
    table_env.execute_sql(f"CREATE TEMPORARY VIEW sink_rows AS {model}")

    # The sink table takes its columns from the model, so a new stream needs no DDL.
    with table_env.execute_sql("DESCRIBE sink_rows").collect() as rows:
        table_columns = ", ".join(f"`{row[0]}` {row[1]}" for row in rows)
    sink = f"lh.{spec.sink.table}"
    table_env.execute_sql(f"CREATE DATABASE IF NOT EXISTS {sink.rsplit('.', 1)[0]}")
    table_env.execute_sql(f"""
        CREATE TABLE IF NOT EXISTS {sink} ({table_columns})
        WITH ('format-version'='2', 'lakehouse.maintenance.class'='streaming',
              'write.metadata.delete-after-commit.enabled'='true', 'write.metadata.previous-versions-max'='20')
    """)
    statements = table_env.create_statement_set()
    statements.add_insert_sql(f"INSERT INTO {sink} SELECT * FROM sink_rows")
    statements.add_insert_sql("INSERT INTO dead_letters SELECT val FROM parsed WHERE e IS NULL")
    statements.execute()
    log.info("submitted stream %s into %s", spec.name, spec.sink.table)


def main(argv: Sequence[str] | None = None) -> None:
    """Entry point."""
    parser = argparse.ArgumentParser(description="Run one stream.")
    parser.add_argument("--stream", type=Path, required=True, help="directory with stream.yaml")
    args = parser.parse_args(argv)
    run(args.stream, JobSettings.from_env(), KafkaConnection.from_env())


if __name__ == "__main__":
    main()
