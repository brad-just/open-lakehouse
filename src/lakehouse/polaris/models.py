"""Models for configuring a Polaris catalog: access levels, privilege grants, storage and the init settings."""

import os
from collections.abc import Mapping
from enum import StrEnum
from typing import Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, SecretStr


class AccessLevel(StrEnum):
    """How much of the catalog a principal may touch. One principal, principal role and catalog role per level."""

    ADMIN = "admin"
    INGEST = "ingest"
    STREAM = "stream"
    READ = "read"

    @property
    def principal(self) -> str:
        """Name of the service principal for this level."""
        return f"lakehouse-{self.value}"

    @property
    def principal_role(self) -> str:
        """Name of the principal role (what the OAuth ``scope`` selects)."""
        return f"lakehouse-{self.value}"

    @property
    def catalog_role(self) -> str:
        """Name of the catalog role holding the privileges."""
        return f"{self.value}"

    @property
    def scope(self) -> str:
        """OAuth scope a client requests to act with this level."""
        return f"PRINCIPAL_ROLE:{self.principal_role}"


class Grant(BaseModel):
    """One privilege on the catalog, or on a namespace within it.

    Attributes:
        privilege: Polaris privilege name, e.g. ``TABLE_READ_DATA``.
        namespace: Namespace the grant is scoped to; ``None`` grants on the whole catalog.
    """

    model_config = ConfigDict(frozen=True)

    privilege: str
    namespace: tuple[str, ...] | None = None

    def to_api(self) -> dict[str, Any]:
        """Render as the ``grant`` object of the management API.

        Returns:
            A JSON-serialisable dict.
        """
        if self.namespace is None:
            return {"type": "catalog", "privilege": self.privilege}
        return {"type": "namespace", "namespace": list(self.namespace), "privilege": self.privilege}


class StorageSpec(BaseModel):
    """Where the catalog keeps table data, in the shape the catalog's ``storageConfigInfo`` expects.

    Attributes:
        storage_type: ``S3`` (also S3-compatible stores) or ``AZURE``.
        base_location: Root location for every table, e.g. ``s3://lakehouse/warehouse``.
        endpoint: Object-store endpoint handed to clients (S3-compatible stores only).
        endpoint_internal: Endpoint the Polaris server itself uses, when different.
        path_style_access: Use path-style S3 addressing (needed for SeaweedFS and MinIO).
        sts_unavailable: The store has no STS, so Polaris cannot vend scoped credentials; clients use their own.
        role_arn: AWS role the server assumes to vend credentials (AWS only).
        region: AWS region.
        tenant_id: Azure tenant (Azure only).
    """

    model_config = ConfigDict(frozen=True)

    storage_type: Literal["S3", "AZURE"] = "S3"
    base_location: str
    endpoint: str | None = None
    endpoint_internal: str | None = None
    path_style_access: bool = False
    sts_unavailable: bool = False
    role_arn: str | None = None
    region: str | None = None
    tenant_id: str | None = None

    def to_api(self) -> dict[str, Any]:
        """Render as ``storageConfigInfo``, omitting unset options.

        Returns:
            A JSON-serialisable dict.
        """
        info: dict[str, Any] = {"storageType": self.storage_type, "allowedLocations": [self.base_location]}
        optional: dict[str, Any] = {
            "endpoint": self.endpoint,
            "endpointInternal": self.endpoint_internal,
            "roleArn": self.role_arn,
            "region": self.region,
            "tenantId": self.tenant_id,
        }
        info.update({k: v for k, v in optional.items() if v})
        if self.path_style_access:
            info["pathStyleAccess"] = True
        if self.sts_unavailable:
            info["stsUnavailable"] = True
        return info


class PrincipalCredentials(BaseModel):
    """The OAuth client credentials of one service principal.

    Attributes:
        client_id: OAuth client id.
        client_secret: OAuth client secret.
    """

    model_config = ConfigDict(frozen=True)

    client_id: str
    client_secret: SecretStr


class InitSettings(BaseModel):
    """Everything the init Job needs, read from environment variables set by the ``polaris-init`` chart.

    Attributes:
        url: Polaris base URL (no path).
        catalog_name: Catalog to create.
        namespaces: Iceberg namespaces to pre-create (the medallion layers).
        writable: Namespaces each confined level may write to.
        root: Credentials of the bootstrapped root principal.
        principals: Credentials to give each access level's service principal.
        storage: Where table data lives.
        wait_seconds: How long to wait for Polaris to answer before giving up.
    """

    model_config = ConfigDict(frozen=True)

    url: str = "http://polaris.polaris.svc.cluster.local:8181"
    catalog_name: str = "lakehouse"
    namespaces: tuple[str, ...] = ("bronze", "silver", "gold")
    writable: dict[AccessLevel, tuple[str, ...]] = {
        AccessLevel.INGEST: ("bronze",),
        AccessLevel.STREAM: ("bronze", "silver"),
    }
    root: PrincipalCredentials
    principals: dict[AccessLevel, PrincipalCredentials] = Field(default_factory=dict)
    storage: StorageSpec
    wait_seconds: int = 300

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> Self:
        """Build settings from environment variables.

        Reads ``POLARIS_URL``, ``CATALOG_NAME``, ``ROOT_CLIENT_ID`` / ``ROOT_CLIENT_SECRET``,
        ``PRINCIPAL_<LEVEL>_CLIENT_ID`` / ``..._CLIENT_SECRET`` per access level, and ``STORAGE_*`` variables.

        Args:
            environ: Mapping to read; defaults to ``os.environ``.

        Returns:
            The settings.

        Raises:
            KeyError: If a required variable is missing.
        """
        env = os.environ if environ is None else environ
        principals = {
            level: PrincipalCredentials(
                client_id=env[f"PRINCIPAL_{level.name}_CLIENT_ID"],
                client_secret=SecretStr(env[f"PRINCIPAL_{level.name}_CLIENT_SECRET"]),
            )
            for level in AccessLevel
        }
        storage = StorageSpec(
            storage_type="AZURE" if env.get("STORAGE_TYPE") == "AZURE" else "S3",
            base_location=env["STORAGE_BASE_LOCATION"],
            endpoint=env.get("STORAGE_ENDPOINT") or None,
            endpoint_internal=env.get("STORAGE_ENDPOINT_INTERNAL") or None,
            path_style_access=env.get("STORAGE_PATH_STYLE") == "true",
            sts_unavailable=env.get("STORAGE_STS_UNAVAILABLE") == "true",
            role_arn=env.get("STORAGE_ROLE_ARN") or None,
            region=env.get("STORAGE_REGION") or None,
            tenant_id=env.get("STORAGE_TENANT_ID") or None,
        )
        kwargs: dict[str, Any] = {}
        if env.get("POLARIS_URL"):
            kwargs["url"] = env["POLARIS_URL"]
        if env.get("CATALOG_NAME"):
            kwargs["catalog_name"] = env["CATALOG_NAME"]
        return cls(
            root=PrincipalCredentials(
                client_id=env["ROOT_CLIENT_ID"], client_secret=SecretStr(env["ROOT_CLIENT_SECRET"])
            ),
            principals=principals,
            storage=storage,
            **kwargs,
        )
