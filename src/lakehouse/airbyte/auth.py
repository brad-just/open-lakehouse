"""Airbyte authentication strategies. Add a new scheme by subclassing ``Authenticator``."""

from abc import ABC, abstractmethod

from lakehouse.airbyte.transport import JsonTransport
from lakehouse.settings import AirbyteSettings


class Authenticator(ABC):
    """Produces the HTTP headers that authenticate a request."""

    @abstractmethod
    def headers(self) -> dict[str, str]:
        """Return the authentication headers for the next request."""


class NoAuth(Authenticator):
    """No authentication (the local profile)."""

    def headers(self) -> dict[str, str]:
        """Return no headers."""
        return {}


class BearerTokenAuth(Authenticator):
    """A static bearer token."""

    def __init__(self, token: str) -> None:
        """Create the authenticator.

        Args:
            token: The bearer token.
        """
        self._token = token

    def headers(self) -> dict[str, str]:
        """Return the ``Authorization`` header."""
        return {"Authorization": f"Bearer {self._token}"}


class ClientCredentialsAuth(Authenticator):
    """Airbyte application credentials, exchanged once for a token and cached."""

    def __init__(self, base_url: str, client_id: str, client_secret: str, transport: JsonTransport) -> None:
        """Create the authenticator.

        Args:
            base_url: Airbyte server base URL.
            client_id: Application client id.
            client_secret: Application client secret.
            transport: Used for the token request.
        """
        self._url = f"{base_url}/api/public/v1/applications/token"
        self._body = {"client_id": client_id, "client_secret": client_secret, "grant-type": "client_credentials"}
        self._transport = transport
        self._token: str | None = None

    def headers(self) -> dict[str, str]:
        """Return the ``Authorization`` header, fetching a token on first use."""
        if self._token is None:
            self._token = str(self._transport.request("POST", self._url, self._body)["access_token"])
        return {"Authorization": f"Bearer {self._token}"}


def authenticator_from_settings(settings: AirbyteSettings, transport: JsonTransport) -> Authenticator:
    """Pick the authentication strategy the settings describe.

    Args:
        settings: Airbyte settings.
        transport: Transport for strategies that need a token request.

    Returns:
        A static token if one is set, else client credentials if both are set, else no authentication.
    """
    if settings.api_token:
        return BearerTokenAuth(settings.api_token.get_secret_value())
    if settings.client_id and settings.client_secret:
        return ClientCredentialsAuth(
            settings.url, settings.client_id, settings.client_secret.get_secret_value(), transport
        )
    return NoAuth()
