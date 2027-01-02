"""Brings a freshly bootstrapped Polaris to the state the platform expects. Safe to run on every deploy."""

import logging
import time
from collections.abc import Callable, Sequence

from lakehouse.polaris.client import PolarisClient, PolarisError, PolarisTransport
from lakehouse.polaris.models import AccessLevel, Grant, InitSettings

log = logging.getLogger(__name__)

_READ = (
    "NAMESPACE_LIST",
    "NAMESPACE_READ_PROPERTIES",
    "TABLE_LIST",
    "TABLE_READ_PROPERTIES",
    "TABLE_READ_DATA",
)
_INGEST = (
    "NAMESPACE_LIST",
    "NAMESPACE_READ_PROPERTIES",
    "NAMESPACE_WRITE_PROPERTIES",
    "TABLE_LIST",
    "TABLE_CREATE",
    "TABLE_DROP",
    "TABLE_READ_PROPERTIES",
    "TABLE_WRITE_PROPERTIES",
    "TABLE_READ_DATA",
    "TABLE_WRITE_DATA",
)
# Stream jobs create tables, add columns and append. They share silver with dbt, so they may not drop anything.
_STREAM = tuple(p for p in _INGEST if p not in ("TABLE_DROP", "NAMESPACE_WRITE_PROPERTIES"))


def grants_for(level: AccessLevel, writable: Sequence[str] = ()) -> tuple[Grant, ...]:
    """The privileges an access level holds.

    ``admin`` manages all content. ``ingest`` and ``stream`` can only work inside the ``writable`` namespaces, and
    ``stream`` cannot drop tables. ``read`` can browse and read everything but change nothing.

    Args:
        level: The access level.
        writable: Namespaces ``ingest`` or ``stream`` is confined to; the other levels ignore it.

    Returns:
        The grants for the level's catalog role.
    """
    if level is AccessLevel.ADMIN:
        return (Grant(privilege="CATALOG_MANAGE_CONTENT"),)
    if level is AccessLevel.INGEST:
        return tuple(Grant(privilege=p, namespace=(namespace,)) for namespace in writable for p in _INGEST)
    if level is AccessLevel.STREAM:
        return tuple(Grant(privilege=p, namespace=(namespace,)) for namespace in writable for p in _STREAM)
    return tuple(Grant(privilege=p) for p in _READ)


class CatalogInitializer:
    """Creates the catalog, the access levels (principals and roles), their credentials and the medallion namespaces."""

    def __init__(
        self,
        settings: InitSettings,
        transport: PolarisTransport,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        """Create the initializer.

        Args:
            settings: What to create.
            transport: HTTP transport to Polaris.
            sleep: Pause function (replaced in tests).
        """
        self._settings = settings
        self._transport = transport
        self._sleep = sleep

    def run(self) -> None:
        """Run every step.

        Raises:
            PolarisError: If Polaris does not become ready in time, or rejects a step.
        """
        root = PolarisClient(self._settings.url, self._settings.root, self._transport)
        self._wait_until_ready(root)
        name = self._settings.catalog_name
        log.info("catalog %s: %s", name, "created" if root.create_catalog(name, self._settings.storage) else "exists")
        # Order matters: the admin level creates the namespaces, and Polaris rejects grants on a missing namespace.
        self._configure_level(root, AccessLevel.ADMIN)
        self._create_namespaces()
        for level in AccessLevel:
            if level is not AccessLevel.ADMIN:
                self._configure_level(root, level)

    def _wait_until_ready(self, root: PolarisClient) -> None:
        """Poll until the root principal can authenticate (Polaris is up and bootstrapped)."""
        waited = 0
        while True:
            try:
                root.authenticate()
                return
            except (PolarisError, OSError) as exc:
                if waited >= self._settings.wait_seconds:
                    raise PolarisError(f"Polaris not ready after {waited}s: {exc}") from exc
                log.info("waiting for Polaris: %s", exc)
                self._sleep(5)
                waited += 5

    def _configure_level(self, root: PolarisClient, level: AccessLevel) -> None:
        """Create one access level end to end and pin its credentials."""
        catalog = self._settings.catalog_name
        root.create_principal_role(level.principal_role)
        root.create_catalog_role(catalog, level.catalog_role)
        for grant in grants_for(level, self._settings.writable.get(level, ())):
            root.grant(catalog, level.catalog_role, grant.to_api())
        root.assign_catalog_role(level.principal_role, catalog, level.catalog_role)
        root.create_principal(level.principal)
        root.set_credentials(level.principal, self._settings.principals[level])
        root.assign_principal_role(level.principal, level.principal_role)
        log.info("access level %s ready (principal %s)", level.value, level.principal)

    def _create_namespaces(self) -> None:
        """Create the medallion namespaces as the admin principal."""
        admin = PolarisClient(
            self._settings.url,
            self._settings.principals[AccessLevel.ADMIN],
            self._transport,
            scope=AccessLevel.ADMIN.scope,
        )
        for namespace in self._settings.namespaces:
            created = admin.create_namespace(self._settings.catalog_name, namespace)
            log.info("namespace %s: %s", namespace, "created" if created else "exists")
