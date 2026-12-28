"""A small client for the Polaris management and OAuth APIs. Every call is idempotent: "already exists" is a result."""

from dataclasses import dataclass, field
from typing import Any, Protocol
from urllib.parse import quote

import requests

from lakehouse.polaris.models import PrincipalCredentials, StorageSpec


class PolarisError(RuntimeError):
    """Polaris answered with an unexpected status."""


@dataclass(frozen=True, slots=True)
class HttpResponse:
    """A decoded HTTP response.

    Attributes:
        status: HTTP status code.
        body: Decoded JSON object (empty when there is no body).
    """

    status: int
    body: dict[str, Any] = field(default_factory=dict)


class PolarisTransport(Protocol):
    """Sends one HTTP request; replaced by a fake in tests."""

    def send(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        json: Any = None,
        form: dict[str, str] | None = None,
    ) -> HttpResponse:
        """Perform the request.

        Args:
            method: HTTP method.
            url: Absolute URL.
            headers: Extra headers.
            json: JSON body, or ``None``.
            form: ``application/x-www-form-urlencoded`` body, or ``None``.

        Returns:
            The response, whatever its status.
        """
        ...


class RequestsPolarisTransport:
    """``PolarisTransport`` implemented with ``requests``."""

    def __init__(self, timeout: float = 30.0) -> None:
        """Create a transport.

        Args:
            timeout: Per-request timeout in seconds.
        """
        self._timeout = timeout

    def send(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        json: Any = None,
        form: dict[str, str] | None = None,
    ) -> HttpResponse:
        """Perform the request (see ``PolarisTransport.send``)."""
        r = requests.request(method, url, headers=headers, json=json, data=form, timeout=self._timeout)
        body: dict[str, Any] = {}
        if r.content:
            try:
                decoded = r.json()
            except ValueError:
                decoded = {}
            body = decoded if isinstance(decoded, dict) else {}
        return HttpResponse(r.status_code, body)


class PolarisClient:
    """Management operations, authenticated as one principal.

    The token is fetched on first use and reused.
    """

    def __init__(
        self,
        base_url: str,
        credentials: PrincipalCredentials,
        transport: PolarisTransport,
        scope: str = "PRINCIPAL_ROLE:ALL",
    ) -> None:
        """Create the client.

        Args:
            base_url: Polaris base URL without a path.
            credentials: OAuth client credentials to authenticate with.
            transport: HTTP transport.
            scope: OAuth scope to request.
        """
        self._base = base_url.rstrip("/")
        self._credentials = credentials
        self._transport = transport
        self._scope = scope
        self._token: str | None = None

    def authenticate(self) -> None:
        """Fetch an access token.

        Raises:
            PolarisError: If Polaris rejects the credentials or is unreachable.
        """
        response = self._transport.send(
            "POST",
            f"{self._base}/api/catalog/v1/oauth/tokens",
            form={
                "grant_type": "client_credentials",
                "client_id": self._credentials.client_id,
                "client_secret": self._credentials.client_secret.get_secret_value(),
                "scope": self._scope,
            },
        )
        token = response.body.get("access_token")
        if response.status != 200 or not isinstance(token, str):
            raise PolarisError(f"token request failed: HTTP {response.status}")
        self._token = token

    def _call(self, method: str, path: str, body: Any = None, *, exists: bool = False) -> HttpResponse:
        """Authenticated request; ``exists`` accepts 409 (already there) as success."""
        if self._token is None:
            self.authenticate()
        response = self._transport.send(
            method, f"{self._base}{path}", headers={"Authorization": f"Bearer {self._token}"}, json=body
        )
        accepted = {200, 201, 204} | ({409} if exists else set())
        if response.status not in accepted:
            raise PolarisError(f"{method} {path} -> HTTP {response.status}: {response.body}")
        return response

    def create_catalog(self, name: str, storage: StorageSpec) -> bool:
        """Create an internal Iceberg catalog.

        Args:
            name: Catalog name.
            storage: Storage configuration.

        Returns:
            ``True`` if created, ``False`` if it already existed.
        """
        body = {
            "catalog": {
                "name": name,
                "type": "INTERNAL",
                "readOnly": False,
                "properties": {"default-base-location": storage.base_location},
                "storageConfigInfo": storage.to_api(),
            }
        }
        return self._call("POST", "/api/management/v1/catalogs", body, exists=True).status != 409

    def create_principal_role(self, name: str) -> bool:
        """Create a principal role.

        Args:
            name: Role name.

        Returns:
            ``True`` if created, ``False`` if it already existed.
        """
        body = {"principalRole": {"name": name}}
        return self._call("POST", "/api/management/v1/principal-roles", body, exists=True).status != 409

    def create_catalog_role(self, catalog: str, name: str) -> bool:
        """Create a catalog role.

        Args:
            catalog: Catalog name.
            name: Role name.

        Returns:
            ``True`` if created, ``False`` if it already existed.
        """
        body = {"catalogRole": {"name": name}}
        path = f"/api/management/v1/catalogs/{quote(catalog)}/catalog-roles"
        return self._call("POST", path, body, exists=True).status != 409

    def grant(self, catalog: str, catalog_role: str, grant: dict[str, Any]) -> None:
        """Grant a privilege to a catalog role (idempotent on the server).

        Args:
            catalog: Catalog name.
            catalog_role: Catalog role receiving the privilege.
            grant: The ``grant`` object (see ``Grant.to_api``).
        """
        path = f"/api/management/v1/catalogs/{quote(catalog)}/catalog-roles/{quote(catalog_role)}/grants"
        self._call("PUT", path, {"grant": grant})

    def assign_catalog_role(self, principal_role: str, catalog: str, catalog_role: str) -> None:
        """Give a principal role a catalog role.

        Args:
            principal_role: Receiving principal role.
            catalog: Catalog name.
            catalog_role: Catalog role to assign.
        """
        path = f"/api/management/v1/principal-roles/{quote(principal_role)}/catalog-roles/{quote(catalog)}"
        self._call("PUT", path, {"catalogRole": {"name": catalog_role}})

    def create_principal(self, name: str) -> bool:
        """Create a service principal.

        Args:
            name: Principal name.

        Returns:
            ``True`` if created, ``False`` if it already existed.
        """
        body = {"principal": {"name": name, "type": "SERVICE"}}
        return self._call("POST", "/api/management/v1/principals", body, exists=True).status != 409

    def set_credentials(self, principal: str, credentials: PrincipalCredentials) -> None:
        """Set a principal's OAuth credentials to known values, so they can be generated outside Polaris.

        Args:
            principal: Principal name.
            credentials: The client id and secret it should have.
        """
        body = {
            "clientId": credentials.client_id,
            "clientSecret": credentials.client_secret.get_secret_value(),
        }
        self._call("POST", f"/api/management/v1/principals/{quote(principal)}/reset", body)

    def assign_principal_role(self, principal: str, principal_role: str) -> None:
        """Give a principal a principal role.

        Args:
            principal: Principal name.
            principal_role: Role to assign.
        """
        path = f"/api/management/v1/principals/{quote(principal)}/principal-roles"
        self._call("PUT", path, {"principalRole": {"name": principal_role}})

    def create_namespace(self, catalog: str, namespace: str) -> bool:
        """Create an Iceberg namespace through the catalog API.

        Args:
            catalog: Catalog name.
            namespace: Single-level namespace.

        Returns:
            ``True`` if created, ``False`` if it already existed.
        """
        path = f"/api/catalog/v1/{quote(catalog)}/namespaces"
        return self._call("POST", path, {"namespace": [namespace], "properties": {}}, exists=True).status != 409
