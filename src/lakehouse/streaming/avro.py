"""Avro in the schema registry's wire format: a zero byte, the schema id, then the Avro body."""

import io
import json
import struct
from collections.abc import Callable, Iterator
from datetime import datetime
from typing import Any

import fastavro

from lakehouse.streaming.generator import EventSource, Record, RecordKind

_HEADER = struct.Struct(">bI")
# Avro type -> Flink SQL type of the decoded column.
_COLUMN_TYPES = {"string": "STRING", "long": "BIGINT", "int": "INT", "double": "DOUBLE", "boolean": "BOOLEAN"}


def columns(schema: dict[str, Any]) -> list[tuple[str, str]]:
    """The columns a record schema decodes to.

    Args:
        schema: An Avro record schema.

    Returns:
        ``(name, Flink SQL type)`` per field, in order. ``timestamp-millis`` is a ``BIGINT`` of epoch milliseconds.

    Raises:
        ValueError: If a field has a type the job cannot map.
    """
    out = []
    for field in schema["fields"]:
        kind = field["type"]
        if isinstance(kind, list) and len(kind) == 2 and "null" in kind:  # ["null", X] is an optional X
            kind = next(k for k in kind if k != "null")
        if isinstance(kind, dict):
            kind = kind.get("type")
        if not isinstance(kind, str) or kind not in _COLUMN_TYPES:
            raise ValueError(f"field '{field['name']}': unsupported Avro type {field['type']}")
        out.append((field["name"], _COLUMN_TYPES[kind]))
    return out


class Decoder:
    """Decodes framed records, fetching each writer schema once."""

    def __init__(self, fetch_schema: Callable[[int], dict[str, Any]]) -> None:
        """Create the decoder.

        Args:
            fetch_schema: Returns the schema registered under an id.
        """
        self._fetch = fetch_schema
        self._parsed: dict[int, Any] = {}

    def decode(self, value: bytes) -> dict[str, Any]:
        """Decode one record.

        Args:
            value: The Kafka message value.

        Returns:
            Field name to value, with timestamps as epoch milliseconds.

        Raises:
            ValueError: If the value is not a framed Avro record.
        """
        if len(value) <= _HEADER.size or value[0] != 0:
            raise ValueError("not a framed Avro record")
        _, schema_id = _HEADER.unpack_from(value)
        if schema_id not in self._parsed:
            self._parsed[schema_id] = fastavro.parse_schema(self._fetch(schema_id))
        record = fastavro.schemaless_reader(io.BytesIO(value[_HEADER.size :]), self._parsed[schema_id], None)
        if not isinstance(record, dict):
            raise ValueError("the schema is not a record")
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
