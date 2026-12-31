"""Kafka and registry round trip, run in the job image by ``test_streaming_platform_round_trip`` with a run id.

Registers a schema, then produces and consumes Avro records on a throwaway topic. The suite passes this file's text to a
pod because Kafka advertises in-cluster addresses, which a port-forward cannot follow.
"""

import io
import os
import sys
import time
from typing import Any

import requests
from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient
from fastavro import schemaless_writer

from lakehouse.streaming.avro import Decoder
from lakehouse.streaming.connection import KafkaConnection
from lakehouse.streaming.registry_client import SchemaRegistry
from lakehouse.streaming.topics import TopicAdmin

COUNT = 20


def _schema(*fields: dict[str, Any]) -> dict[str, Any]:
    return {"type": "record", "name": "Probe", "fields": [{"name": "n", "type": "long"}, *fields]}


def _check_compatibility(registry: SchemaRegistry, subject: str) -> None:
    registry.register(subject, _schema({"name": "note", "type": "string", "default": ""}))
    try:
        registry.register(subject, _schema({"name": "note", "type": "string"}, {"name": "bad", "type": "string"}))
    except requests.HTTPError as error:
        if error.response.status_code != 409:
            raise
    else:
        raise AssertionError("the registry accepted a new field without a default")


def _check_wrong_password(connection: KafkaConnection) -> None:
    config = {**connection.client_config(), "sasl.password": "wrong", "log_level": 0}
    try:
        AdminClient(config).list_topics(timeout=8)
    except KafkaException:
        return
    raise AssertionError("the broker accepted a wrong password")


def _consume(connection: KafkaConnection, topic: str, decoder: Decoder) -> list[int]:
    consumer = Consumer({**connection.client_config(), "group.id": topic, "auto.offset.reset": "earliest"})
    consumer.subscribe([topic])
    numbers: list[int] = []
    deadline = time.monotonic() + 60
    try:
        while len(numbers) < COUNT and time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is not None and message.error() is None:
                numbers.append(decoder.decode(message.value() or b"")["n"])
    finally:
        consumer.close()
    return numbers


def main(run_id: str) -> None:
    """Run the round trip; any failure raises."""
    topic = f"smoke.{run_id}"
    connection = KafkaConnection.from_env()
    registry_url = os.environ["SCHEMA_REGISTRY_URL"]
    registry = SchemaRegistry(registry_url)
    assert TopicAdmin(connection).create(topic)
    try:
        schema_id = registry.register(f"{topic}-value", _schema())
        producer = Producer(connection.client_config())
        for n in range(COUNT):
            body = io.BytesIO()
            schemaless_writer(body, _schema(), {"n": n})
            producer.produce(topic, value=b"\0" + schema_id.to_bytes(4, "big") + body.getvalue())
        assert producer.flush(30) == 0, "undelivered records"
        assert _consume(connection, topic, Decoder(registry.fetch)) == list(range(COUNT))
        _check_compatibility(registry, f"{topic}-value")
        _check_wrong_password(connection)
    finally:
        admin = AdminClient(connection.client_config())  # must outlive the request
        admin.delete_topics([topic])[topic].result()
        requests.delete(f"{registry_url}/subjects/{topic}-value", timeout=30)
    print("round trip ok")


main(sys.argv[1])
