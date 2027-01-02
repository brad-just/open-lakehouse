"""Avro in the schema registry's wire format: a zero byte, the schema id, then the Avro body."""

import io
import json
import struct
from collections.abc import Callable, Iterator
from datetime import datetime
from typing import Any

import fastavro

from lakehouse.streaming.generator import EventSource, Record, RecordKind
from lakehouse.streaming.registry_client import UnknownSchemaError

_HEADER = struct.Struct(">bI")


class UndecodableRecordError(ValueError):
    """The record itself is unusable: reading it again can never succeed, so it is a dead letter."""


class Decoder:
    """Decodes framed records, fetching each writer schema once."""

    def __init__(
        self, fetch_schema: Callable[[int], dict[str, Any]], reader_schema: dict[str, Any] | None = None
    ) -> None:
        """Create the decoder.

        Args:
            fetch_schema: Returns the schema registered under an id.
            reader_schema: What the caller expects: records written before a field existed get its default. Without it,
                records come back as they were written.
        """
        self._fetch = fetch_schema
        self._reader = None if reader_schema is None else fastavro.parse_schema(reader_schema)
        self._parsed: dict[int, Any] = {}

    def decode(self, value: bytes) -> dict[str, Any]:
        """Decode one record.

        Args:
            value: The Kafka message value.

        Returns:
            Field name to value, with timestamps as epoch milliseconds.

        Raises:
            UndecodableRecordError: If the value is not a framed Avro record of a registered Avro schema. Anything else,
                such as a registry that does not answer, says nothing about the record and is raised as it is.
        """
        if len(value) <= _HEADER.size or value[0] != 0:
            raise UndecodableRecordError("not a framed Avro record")
        _, schema_id = _HEADER.unpack_from(value)
        if schema_id not in self._parsed:
            try:
                schema = self._fetch(schema_id)
            except UnknownSchemaError as error:
                raise UndecodableRecordError(str(error)) from error
            try:
                self._parsed[schema_id] = fastavro.parse_schema(schema)
            except Exception as error:  # noqa: BLE001 - many types for a schema that is not Avro, and no I/O here
                raise UndecodableRecordError(f"schema {schema_id} is not Avro: {error}") from error
        body = io.BytesIO(value[_HEADER.size :])
        try:
            record = fastavro.schemaless_reader(body, self._parsed[schema_id], self._reader)
        except Exception as error:  # noqa: BLE001 - fastavro raises many types for corrupt bytes, and does no I/O here
            raise UndecodableRecordError(f"schema {schema_id}: {error}") from error
        if not isinstance(record, dict):
            raise UndecodableRecordError("the schema is not a record")
        return {
            name: round(item.timestamp() * 1000) if isinstance(item, datetime) else item
            for name, item in record.items()
        }


class AvroEventSource:
    """Re-encodes a source of JSON events as framed Avro. Malformed records pass through unchanged."""

    def __init__(self, source: EventSource, schema: dict[str, Any], schema_id: int) -> None:
        """Wrap a source.

        Args:
            source: Produces JSON event bodies.
            schema: Writer schema.
            schema_id: Its id in the registry.
        """
        self._source = source
        self._schema = fastavro.parse_schema(schema)
        self._timestamps = [
            f["name"]
            for f in schema["fields"]
            if isinstance(f["type"], dict) and f["type"].get("logicalType") == "timestamp-millis"
        ]
        self._header = _HEADER.pack(0, schema_id)

    def records(self) -> Iterator[Record]:
        """Yield the wrapped source's records, encoded.

        Yields:
            The next record.
        """
        for record in self._source.records():
            if record.kind is RecordKind.MALFORMED:
                yield record
                continue
            body = json.loads(record.value)
            for name in self._timestamps:
                body[name] = datetime.fromisoformat(body[name])
            out = io.BytesIO()
            out.write(self._header)
            fastavro.schemaless_writer(out, self._schema, body)
            yield Record(record.key, out.getvalue(), record.kind)
