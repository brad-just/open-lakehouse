"""Checks for the component registry, profiles and storage backends."""

from pydantic import ValidationError

from lakehouse.checks.base import Check, Finding, RepoContext, describe
from lakehouse.models import Profile, Registry


class RegistryCheck(Check):
    """The registry parses, its dependency graph is sound and each component has its files."""

    name = "registry"

    def run(self, ctx: RepoContext) -> list[Finding]:
        """Validate the registry file, its ``needs`` graph and component files."""
        path = ctx.root / "components" / "registry.yaml"
        try:
            registry = Registry.from_file(path)
        except ValidationError as e:
            return [self.finding(f"components/registry.yaml: {describe(e)}")]
        out = [self.finding(f"{n} needs unknown component {d}") for n, d in registry.unknown_needs()]
        out += [self.finding("dependency cycle: " + " -> ".join(c)) for c in registry.cycles()]
        for name, comp in registry.components.items():
            if not (ctx.root / "components" / name / "values.yaml.gotmpl").is_file():
                out.append(self.finding(f"components/{name}/values.yaml.gotmpl missing"))
            if comp.repo == "local":
                if not (ctx.root / comp.chart).is_dir():
                    out.append(self.finding(f"local chart {comp.chart} missing"))
            elif comp.repo not in registry.repositories:
                out.append(self.finding(f"{name} uses unknown repo {comp.repo}"))
        return out


class ProfileCheck(Check):
    """Every profile parses, overrides known components, and its storage backend covers every component."""

    name = "profiles"

    def run(self, ctx: RepoContext) -> list[Finding]:
        """Validate profiles and the storage backends they select."""
        out: list[Finding] = []
        registry = ctx.registry
        backends: set[str] = set()
        for path in sorted((ctx.root / "profiles").glob("*/profile.yaml")):
            rel = path.relative_to(ctx.root)
            try:
                profile = Profile.from_file(path)
            except ValidationError as e:
                out.append(self.finding(f"{rel}: {describe(e)}"))
                continue
            backends.add(profile.storage.backend)
            for name in profile.components or {}:
                if registry is not None and name not in registry.components:
                    out.append(self.finding(f"{rel} overrides unknown component {name}"))
        if registry is not None:
            for backend in sorted(backends):
                for name, comp in registry.components.items():
                    if (
                        "storage" in comp.uses
                        and not (ctx.root / "backends" / "storage" / backend / f"{name}.yaml.gotmpl").is_file()
                    ):
                        out.append(self.finding(f"storage backend {backend} lacks {name}.yaml.gotmpl"))
        return out
