"""The ``streaming/<name>/stream.yaml`` format: one Kafka topic landed in one Iceberg table."""

from pathlib import Path
from typing import Annotated, Self

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from lakehouse.models.yamlio import read_yaml

StreamName = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9_]{0,40}$")]
TopicName = Annotated[str, StringConstraints(pattern=r"^[a-zA-Z0-9._-]{1,200}$")]
# Only bronze: silver needs a new catalog access level first (docs/streaming.md, phase 3).
BronzeTable = Annotated[str, StringConstraints(pattern=r"^bronze\.[a-z][a-z0-9_]*$")]
FileName = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9._-]+$")]

MODEL_FILE = "bronze.sql"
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


class StreamSpec(BaseModel):
    """A complete stream definition.

    Attributes:
        name: Stream name; also the directory name and, with ``-`` for ``_``, the job name.
        description: Free text.
        source: The Kafka side.
        sink: The Iceberg side.
        checkpoint_seconds: Checkpoint interval, which is also how often new rows become visible.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: StreamName
    description: str | None = None
    source: StreamSource
    sink: StreamSink
    checkpoint_seconds: int = Field(default=10, ge=5, le=30)  # rule S3

    @property
    def job_name(self) -> str:
        """The Kubernetes name of the job."""
        return self.name.replace("_", "-")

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
