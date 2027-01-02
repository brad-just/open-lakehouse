"""The ``components/registry.yaml`` format: every deployable component and its chart."""

from collections.abc import Mapping
from pathlib import Path
from typing import Annotated, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from lakehouse.models.yamlio import read_yaml

HttpsUrl = Annotated[str, StringConstraints(pattern=r"^https://")]


class Requires(BaseModel):
    """Backends a component requires; every given key must match the profile (keys are ANDed)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    storage: list[str] = Field(default_factory=list)
    postgres: list[str] = Field(default_factory=list)
    secrets: list[str] = Field(default_factory=list)
    streaming: list[str] = Field(default_factory=list)

    def met_by(self, backends: Mapping[str, str]) -> bool:
        """Whether a profile's backends satisfy every requirement.

        Args:
            backends: Selected backend per kind (``Profile.backends``).

        Returns:
            True when each requirement that is set contains the selected backend.
        """
        wanted: dict[str, list[str]] = self.model_dump()
        return all(not allowed or backends[kind] in allowed for kind, allowed in wanted.items())


class Component(BaseModel):
    """One Helm release the platform can deploy.

    Attributes:
        repo: Key into ``Registry.repositories`` (``local`` = ``./charts/<chart>``).
        chart: Chart name.
        version: Exact pinned chart version.
        namespace: Target namespace.
        enabled: Default on/off; profiles override it.
        needs: Components that must be ready first (drives deploy order).
        uses: Backend contracts consumed (selects ``backends/<kind>/<backend>/<name>.yaml.gotmpl``).
        requires: Only deploy when the selected backends match.
        postgres_create_db: Grant the in-cluster DB role CREATEDB.
        catalog: Access level to the Iceberg catalog this component gets (see ``lakehouse.polaris``).
        timeout: Helm timeout in seconds.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, populate_by_name=True)

    repo: str
    chart: str
    version: Annotated[str, StringConstraints(pattern=r"^[0-9]+\.[0-9]+\.[0-9]+")]
    namespace: Annotated[str, StringConstraints(pattern=r"^[a-z0-9-]+$")]
    enabled: bool
    needs: list[str] = Field(default_factory=list)
    uses: list[Literal["storage", "postgres", "streaming"]] = Field(default_factory=list)
    requires: Requires | None = None
    postgres_create_db: bool | None = Field(default=None, alias="postgresCreateDb")
    catalog: Literal["admin", "ingest", "stream", "read"] | None = None
    timeout: int | None = Field(default=None, ge=60)


class Registry(BaseModel):
    """The whole registry: Helm repositories plus components."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    repositories: dict[str, HttpsUrl]
    components: dict[str, Component]

    @classmethod
    def from_file(cls, path: Path) -> Self:
        """Load and validate the registry file.

        Args:
            path: Path to ``registry.yaml``.

        Returns:
            The validated registry.
        """
        return cls.model_validate(read_yaml(path))

    def unknown_needs(self) -> list[tuple[str, str]]:
        """Dependencies that name a component which does not exist.

        Returns:
            ``(component, missing dependency)`` pairs.
        """
        return [(n, d) for n, c in self.components.items() for d in c.needs if d not in self.components]

    def cycles(self) -> list[list[str]]:
        """Dependency cycles in ``needs``.

        Returns:
            One path per cycle found, e.g. ``["a", "b", "a"]``.
        """
        found: list[list[str]] = []

        def visit(node: str, stack: list[str]) -> None:
            if node in stack:
                found.append([*stack, node])
                return
            for dep in self.components[node].needs:
                if dep in self.components:
                    visit(dep, [*stack, node])

        for name in self.components:
            visit(name, [])
        return found
