"""HTTP transport abstraction so the client can be tested without a network."""

from typing import Any, Protocol

import requests


class JsonTransport(Protocol):
    """Sends a JSON request and returns the decoded JSON body."""

    def request(self, method: str, url: str, body: Any = None, headers: dict[str, str] | None = None) -> dict[str, Any]:
        """Perform one request.

        Args:
            method: HTTP method.
            url: Absolute URL.
            body: JSON-serialisable request body, or ``None``.
            headers: Extra request headers.

        Returns:
            The decoded JSON object (empty when the response has no body).

        Raises:
            RuntimeError: On a non-2xx response.
        """
        ...


class RequestsTransport:
    """``JsonTransport`` implemented with ``requests``."""

    def __init__(self, timeout: float = 180.0) -> None:
        """Create a transport.

        Args:
            timeout: Per-request timeout in seconds. Starting a sync can take over a minute on a busy node.
        """
        self._timeout = timeout

    def request(self, method: str, url: str, body: Any = None, headers: dict[str, str] | None = None) -> dict[str, Any]:
        """Perform one request (see ``JsonTransport.request``)."""
        r = requests.request(method, url, json=body, headers=headers, timeout=self._timeout)
        if not r.ok:
            raise RuntimeError(f"{method} {url} -> HTTP {r.status_code}: {r.text[:500]}")
        decoded: dict[str, Any] = r.json() if r.content else {}
        return decoded
