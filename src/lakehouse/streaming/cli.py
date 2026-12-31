"""``lakehouse-events``: publish synthetic purchases to stdout or a Kafka topic."""

import argparse
import logging
import os
import sys
import time
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime

from pydantic import BaseModel, ConfigDict, Field

from lakehouse.streaming.generator import EventSource, GeneratorSettings, SyntheticPurchaseSource
from lakehouse.streaming.publisher import Publisher
from lakehouse.streaming.sinks import EventSink, KafkaSink, LineSink

log = logging.getLogger(__name__)


class PublishSettings(BaseModel):
    """Validated command line.

    Attributes:
        count: Records to send.
        rate: Records per second; 0 is unlimited.
        bootstrap_servers: Kafka brokers; ``None`` writes to stdout.
        topic: Kafka topic.
        generator: What to generate.
        registry_url: Schema registry; when set, events are sent as Avro with the topic's newest schema, else as JSON.
    """

    model_config = ConfigDict(frozen=True)

    count: int = Field(ge=1)
    rate: float = Field(ge=0)
    bootstrap_servers: str | None
    topic: str = Field(min_length=1)
    generator: GeneratorSettings
    registry_url: str | None = None


def parse_settings(argv: Sequence[str]) -> PublishSettings:
    """Parse and validate arguments.

    Args:
        argv: Arguments without the program name.

    Returns:
        The settings.

    Raises:
        pydantic.ValidationError: If a value is out of range.
    """
    parser = argparse.ArgumentParser(prog="lakehouse-events", description="Publish synthetic purchase events.")
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--rate", type=float, default=10.0, help="records per second, 0 = unlimited")
    parser.add_argument(
        "--bootstrap-servers",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS"),
        help="Kafka brokers, default $KAFKA_BOOTSTRAP_SERVERS; without either, print to stdout",
    )
    parser.add_argument("--topic", default="events.purchases")
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--run-id", default=uuid.uuid4().hex[:8])
    parser.add_argument("--duplicate-rate", type=float, default=0.0)
    parser.add_argument("--late-rate", type=float, default=0.0)
    parser.add_argument("--malformed-rate", type=float, default=0.0)
    parser.add_argument(
        "--registry-url",
        default=os.environ.get("SCHEMA_REGISTRY_URL"),
        help="with --avro, default $SCHEMA_REGISTRY_URL",
    )
    parser.add_argument("--avro", action="store_true", help="send Avro with the topic's registered schema, not JSON")
    args = parser.parse_args(argv)
    if args.avro and not args.registry_url:
        parser.error("--avro needs --registry-url")
    return PublishSettings(
        registry_url=args.registry_url if args.avro else None,
        count=args.count,
        rate=args.rate,
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        generator=GeneratorSettings(
            run_id=args.run_id,
            seed=args.seed,
            duplicate_rate=args.duplicate_rate,
            late_rate=args.late_rate,
            malformed_rate=args.malformed_rate,
        ),
    )


def _sink(settings: PublishSettings) -> EventSink:
    if settings.bootstrap_servers is None:
        return LineSink(sys.stdout)
    # Imported here so printing events needs no Kafka client (it comes with the `streaming` extra).
    from confluent_kafka import Producer

    from lakehouse.streaming.connection import KafkaConnection

    connection = KafkaConnection.from_env(bootstrap_servers=settings.bootstrap_servers)
    producer = Producer({**connection.client_config(), "enable.idempotence": True})
    return KafkaSink(producer, settings.topic)


def _encoded(settings: PublishSettings, source: EventSource) -> EventSource:
    if settings.registry_url is None:
        return source
    # Imported here so that JSON events need no Avro library.
    from lakehouse.streaming.avro import AvroEventSource
    from lakehouse.streaming.registry_client import SchemaRegistry

    # Producers use what the stream's deploy registered; they never register a schema themselves (rule S7).
    schema_id, schema = SchemaRegistry(settings.registry_url).latest(f"{settings.topic}-value")
    return AvroEventSource(source, schema, schema_id)


def main() -> int:
    """Run the producer.

    Returns:
        Process exit code.
    """
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")  # logs go to stderr
    settings = parse_settings(sys.argv[1:])
    source = SyntheticPurchaseSource(settings.generator, lambda: datetime.now(UTC))
    summary = Publisher(_encoded(settings, source), _sink(settings), time.monotonic, time.sleep).run(
        settings.count, settings.rate
    )
    counts = ", ".join(f"{kind}={n}" for kind, n in sorted(summary.by_kind.items()))
    log.info("run %s: sent %d records (%s)", settings.generator.run_id, summary.total, counts)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
