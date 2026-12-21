"""Airbyte public-API client with pluggable authentication."""

from lakehouse.airbyte.auth import (
    Authenticator,
    BearerTokenAuth,
    ClientCredentialsAuth,
    NoAuth,
    authenticator_from_settings,
)
from lakehouse.airbyte.client import AirbyteClient, AirbyteError
from lakehouse.airbyte.models import Connection, Job
from lakehouse.airbyte.transport import JsonTransport, RequestsTransport

__all__ = [
    "AirbyteClient",
    "AirbyteError",
    "Authenticator",
    "BearerTokenAuth",
    "ClientCredentialsAuth",
    "Connection",
    "Job",
    "JsonTransport",
    "NoAuth",
    "RequestsTransport",
    "authenticator_from_settings",
]
