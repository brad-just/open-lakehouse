"""The check interface and the shared view of the repository checks run against."""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path

from pydantic import ValidationError

from lakehouse.models import PipelineSpec, Profile, Registry


@dataclass(frozen=True, slots=True)
class Finding:
    """One problem found by a check.

    Attributes:
        check: Name of the check that found it.
        message: Human-readable description, including the file.
    """

    check: str
    message: str


def describe(error: ValidationError) -> str:
    """Flatten a pydantic error into one line.

    Args:
        error: The validation error.

    Returns:
        ``location: message`` pairs joined with ``; ``.
    """
    return "; ".join(f"{'/'.join(map(str, e['loc'])) or '<root>'}: {e['msg']}" for e in error.errors())


@dataclass(frozen=True)
class RepoContext:
    """Read-only view of a checkout, with parsed files cached.

    Attributes:
        root: Repository root.
    """

    root: Path

    @cached_property
    def registry(self) -> Registry | None:
        """The parsed registry, or ``None`` when it is invalid (``RegistryCheck`` reports why)."""
        try:
            return Registry.from_file(self.root / "components" / "registry.yaml")
        except (ValidationError, ValueError, OSError):
            return None

    @cached_property
    def profiles(self) -> dict[str, Profile]:
        """Valid profiles by environment name (invalid ones are reported by ``ProfileCheck``)."""
        found: dict[str, Profile] = {}
        for path in sorted((self.root / "profiles").glob("*/profile.yaml")):
            try:
                found[path.parent.name] = Profile.from_file(path)
            except (ValidationError, ValueError, OSError):
                continue
        return found

    def pipeline_files(self) -> list[Path]:
        """All ``pipelines/*/pipeline.yaml`` files."""
        return sorted((self.root / "pipelines").glob("*/pipeline.yaml"))

    def pipelines(self) -> dict[str, PipelineSpec]:
        """Valid pipelines by name (invalid ones are reported by ``PipelineCheck``)."""
        found: dict[str, PipelineSpec] = {}
        for path in self.pipeline_files():
            try:
                found[path.parent.name] = PipelineSpec.from_file(path)
            except (ValidationError, ValueError, OSError):
                continue
        return found


class Check(ABC):
    """One independent validation. Implementations are small and return findings instead of exiting."""

    name: str

    @abstractmethod
    def run(self, ctx: RepoContext) -> list[Finding]:
        """Run the check.

        Args:
            ctx: The repository to check.

        Returns:
            Problems found; empty when the check passes.
        """

    def finding(self, message: str) -> Finding:
        """Create a finding attributed to this check."""
        return Finding(self.name, message)
