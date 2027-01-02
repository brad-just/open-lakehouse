"""The ``streaming/<name>/stream.yaml`` format: one Kafka topic landed in bronze and, optionally, silver."""

from pathlib import Path
from typing import Annotated, Self

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from lakehouse.models.yamlio import read_yaml

StreamName = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_]{0,40}$")]
TopicName = Annotated[str, StringConstraints(pattern=r"^[a-zA-Z0-9._-]{1,200}$")]
BronzeTable = Annotated[str, StringConstraints(pattern=r"^bronze\.[a-z][a-z0-9_]*$")]
SilverTable = Annotated[str, StringConstraints(pattern=r"^silver\.[a-z][a-z0-9_]*$")]
ColumnName = Annotated[str, StringConstraints(pattern=r"^[A-Za-z][A-Za-z0-9_]*$")]
FileName = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9._-]+$")]

MODEL_FILE = "bronze.sql"
SILVER_FILE = "silver.sql"
# What the models select from: every decoded event, and the same without repeats (only with `silver.deduplicate`).
EVENTS_VIEW = "events"
DEDUPLICATED_VIEW = "deduplicated"
# Columns the runner adds to `events`; every bronze table keeps them (rule S9).
LINEAGE_COLUMNS = ("_kafka_topic", "_kafka_partition", "_kafka_offset", "_ingested_at")


class StreamSource(BaseModel):
    """Where a stream reads from.

    Attributes:
        topic: Kafka topic; its dead-letter topic is ``<topic>.dlq``.
        schema_file: Avro schema file in the stream's directory (``schema`` in YAML).
    """

    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)

    topic: TopicName
    schema_file: FileName = Field(alias="schema")

    @property
    def dead_letter_topic(self) -> str:
        """Where undecodable records go."""
        return f"{self.topic}.dlq"

    @property
    def subject(self) -> str:
        """Registry subject of the topic's values."""
        return f"{self.topic}-value"


class StreamSink(BaseModel):
    """Where a stream writes to.

    Attributes:
        table: ``bronze.<table>`` in the Iceberg catalog.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    table: BronzeTable


class Deduplicate(BaseModel):
    """Which repeated events silver drops (rule S6).

    Attributes:
        key: Schema fields that identify an event; they must not be optional.
        window_minutes: How long after an event first arrives its repeats are dropped. It is the lifetime of the state,
            so it decides how much the job remembers; later repeats get through.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    key: list[ColumnName] = Field(min_length=1)
    window_minutes: int = Field(default=60, ge=1, le=1440)


class StreamSilver(BaseModel):
    """The cleaned, row-level table the same job writes from ``silver.sql``.

    Attributes:
        table: ``silver.<table>`` in the Iceberg catalog.
        deduplicate: Drop repeated events; without it silver has every event.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    table: SilverTable
    deduplicate: Deduplicate | None = None

    @property
    def source_view(self) -> str:
        """The view ``silver.sql`` selects from."""
        return DEDUPLICATED_VIEW if self.deduplicate else EVENTS_VIEW


class StreamDbt(BaseModel):
    """When Airflow builds the stream's dbt models (DAG ``stream_<name>``).

    Attributes:
        schedule: Airflow cron expression or preset.
        select: Any dbt node selector. Defaults to ``tag:<stream name>``.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    schedule: str = Field(min_length=1)
    select: str | None = None


class StreamSpec(BaseModel):
    """A complete stream definition.

    Attributes:
        name: Stream name; also the directory name and, with ``-`` for ``_``, the job name.
        description: Free text.
        source: The Kafka side.
        sink: The bronze table.
        silver: An optional silver table.
        dbt: When to build dbt models on top, if there are any.
        checkpoint_seconds: Checkpoint interval, which is also how often new rows become visible.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: StreamName
    description: str | None = None
    source: StreamSource
    sink: StreamSink
    silver: StreamSilver | None = None
    dbt: StreamDbt | None = None
    checkpoint_seconds: int = Field(default=10, ge=5, le=30)  # rule S3

    @property
    def job_name(self) -> str:
        """The Kubernetes name of the job."""
        return self.name.replace("_", "-")

    @property
    def tables(self) -> list[str]:
        """Every table the stream writes."""
        return [self.sink.table, *([self.silver.table] if self.silver else [])]

    @property
    def dbt_select(self) -> str:
        """The dbt selector for this stream's models."""
        return (self.dbt.select if self.dbt else None) or f"tag:{self.name}"

    @classmethod
    def from_file(cls, path: Path) -> Self:
        """Load and validate a ``stream.yaml``.

        Args:
            path: Path to the file; its parent directory name must equal the stream name.

        Returns:
            The validated spec.

        Raises:
            ValueError: If the directory name does not match the stream name.
            pydantic.ValidationError: If the content is invalid.
        """
        spec = cls.model_validate(read_yaml(path))
        if spec.name != path.parent.name:
            raise ValueError(f"name '{spec.name}' must equal the directory name '{path.parent.name}'")
        return spec
