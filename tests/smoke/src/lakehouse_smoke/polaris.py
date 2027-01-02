"""Talk to the Polaris REST catalog as one of the platform's access levels (admin, ingest, stream, read)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import requests

from lakehouse_smoke import env

CATALOG = "lakehouse"


@dataclass(frozen=True, slots=True)
class CatalogSession:
    """An authenticated view of the catalog for one access level.

    Attributes:
        base_url: Catalog API URL, e.g. ``http://127.0.0.1:1234/api/catalog``.
        token: OAuth access token for the level's principal.
    """

    base_url: str
    token: str

    @classmethod
    def open(cls, level: str) -> CatalogSession:
        """Authenticate as an access level, using the credentials the platform chart generated.

        Args:
            level: ``admin``, ``ingest``, ``stream`` or ``read``.

        Returns:
            A session for that level.
        """
        ns = env.namespace("polaris")
        creds = env.secret(ns, "polaris-principals")
        base = env.url(ns, "polaris", 8181)
        response = requests.post(
            f"{base}/api/catalog/v1/oauth/tokens",
            data={
                "grant_type": "client_credentials",
                "client_id": creds[f"{level}-client-id"],
                "client_secret": creds[f"{level}-client-secret"],
                "scope": f"PRINCIPAL_ROLE:lakehouse-{level}",
            },
            timeout=30,
        )
        response.raise_for_status()
        return cls(f"{base}/api/catalog", response.json()["access_token"])

    def request(self, method: str, path: str, body: Any = None) -> requests.Response:
        """Call the catalog API.

        Args:
            method: HTTP method.
            path: Path below ``/api/catalog/v1/<catalog>``.
            body: JSON body, or ``None``.

        Returns:
            The raw response (callers assert on the status).
        """
        return requests.request(
            method,
            f"{self.base_url}/v1/{CATALOG}{path}",
            json=body,
            headers={"Authorization": f"Bearer {self.token}"},
            timeout=60,
        )

    def create_table(self, namespace: str, name: str) -> requests.Response:
        """Create a one-column table.

        Args:
            namespace: Namespace to create it in.
            name: Table name.

        Returns:
            The raw response.
        """
        schema = {
            "type": "struct",
            "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": False, "type": "int"}],
        }
        return self.request("POST", f"/namespaces/{namespace}/tables", {"name": name, "schema": schema})
