"""Schema registry access through the Confluent-compatible API."""

import json
from typing import Any

import requests
from pydantic import BaseModel, Field


class _Registered(BaseModel):
    id: int


class _Version(BaseModel):
    id: int
    definition: str = Field(alias="schema")


class _Stored(BaseModel):
    definition: str = Field(alias="schema")


class SchemaRegistry:
    """Registers and fetches Avro schemas."""

    def __init__(self, url: str, timeout: float = 30.0) -> None:
        """Create the client.

        Args:
            url: Base URL of the compatible API, e.g. ``http://registry:8080/apis/ccompat/v7``.
            timeout: Seconds per request.
        """
        self._url = url.rstrip("/")
        self._timeout = timeout

    def register(self, subject: str, schema: dict[str, Any]) -> int:
        """Register a schema (a no-op if it is already there).

        Args:
            subject: Usually ``<topic>-value``.
            schema: Avro schema.

        Returns:
            The schema id.
        """
        response = requests.post(
            f"{self._url}/subjects/{subject}/versions", json={"schema": json.dumps(schema)}, timeout=self._timeout
        )
        response.raise_for_status()
        return _Registered.model_validate(response.json()).id

    def latest(self, subject: str) -> tuple[int, dict[str, Any]]:
        """The newest schema of a subject.

        Args:
            subject: Usually ``<topic>-value``.

        Returns:
            Its id and the Avro schema.
        """
        response = requests.get(f"{self._url}/subjects/{subject}/versions/latest", timeout=self._timeout)
        response.raise_for_status()
        found = _Version.model_validate(response.json())
        schema: dict[str, Any] = json.loads(found.definition)
        return found.id, schema

    def fetch(self, schema_id: int) -> dict[str, Any]:
        """The schema registered under an id.

        Args:
            schema_id: Registry id.

        Returns:
            The Avro schema.
        """
        response = requests.get(f"{self._url}/schemas/ids/{schema_id}", timeout=self._timeout)
        response.raise_for_status()
        schema: dict[str, Any] = json.loads(_Stored.model_validate(response.json()).definition)
        return schema
