"""What a stream needs before its job starts: ``python -m lakehouse.streaming.prepare <stream dir>...``.

Registers the stream's schema and creates its topics. Safe to repeat. The stream-jobs chart runs it before every deploy,
so a schema the registry refuses stops the deploy while the running jobs continue.
"""

import json
import logging
import os
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any, Protocol

import requests

from lakehouse.models.stream import StreamSpec

log = logging.getLogger(__name__)


class Topics(Protocol):
    """Creates Kafka topics (``TopicAdmin``)."""

    def create(self, topic: str) -> bool:
        """Create a topic unless it exists; returns whether it was created."""


class Schemas(Protocol):
    """Registers schemas (``SchemaRegistry``)."""

    def register(self, subject: str, schema: dict[str, Any]) -> int:
        """Register a schema and return its id."""


class StreamPreparer:
    """Brings the broker and the registry to the state a stream declares."""

    def __init__(self, topics: Topics, schemas: Schemas) -> None:
        """Create the preparer.

        Args:
            topics: Kafka topics.
            schemas: Schema registry.
        """
        self._topics = topics
        self._schemas = schemas

    def prepare(self, stream_dir: Path) -> None:
        """Register the stream's schema, then create its topic and dead-letter topic.

        Args:
            stream_dir: The stream's directory.

        Raises:
            requests.HTTPError: If the registry refuses the schema.
        """
        source = StreamSpec.from_file(stream_dir / "stream.yaml").source
        schema = json.loads((stream_dir / source.schema_file).read_text(encoding="utf-8"))
        # The schema goes first: it is what can be refused, and then nothing has changed yet.
        log.info("subject %s: schema id %d", source.subject, self._schemas.register(source.subject, schema))
        for topic in (source.topic, source.dead_letter_topic):
            log.info("topic %s: %s", topic, "created" if self._topics.create(topic) else "exists")


def main(argv: Sequence[str]) -> int:
    """Entry point; returns the process exit code."""
    # Imported here so that the class can be tested without a Kafka client.
    from lakehouse.streaming.connection import KafkaConnection
    from lakehouse.streaming.registry_client import SchemaRegistry
    from lakehouse.streaming.topics import TopicAdmin

    logging.basicConfig(level=logging.INFO, format="%(message)s")
    if not argv:
        log.error("usage: prepare <stream dir>...")
        return 2
    preparer = StreamPreparer(TopicAdmin(KafkaConnection.from_env()), SchemaRegistry(os.environ["SCHEMA_REGISTRY_URL"]))
    for stream_dir in argv:
        try:
            preparer.prepare(Path(stream_dir))
        except requests.HTTPError as error:
            log.error(
                "%s: the schema registry answered %s: %s", stream_dir, error.response.status_code, error.response.text
            )
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
