"""What the dbt project writes, for the checks on pipelines and streams."""

import re
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from lakehouse.models.yamlio import read_yaml

_CONFIG_BLOCK = re.compile(r"{{\s*config\((.*?)\)\s*}}", re.DOTALL)


class DbtProject:
    """Read-only view of ``dbt/``."""

    def __init__(self, root: Path) -> None:
        """Read the project file.

        Args:
            root: Repository root.
        """
        self._models = root / "dbt" / "models"
        project = root / "dbt" / "dbt_project.yml"
        content = read_yaml(project) if project.is_file() else {}
        self._configured: dict[str, Any] = (content.get("models") or {}).get("lakehouse") or {}

    def problems(self, name: str, select: str | None, source: str) -> list[str]:
        """What is missing for ``dbt build`` to find the models of a pipeline or stream.

        Args:
            name: Pipeline or stream name.
            select: Its own dbt selector, if it has one.
            source: File that declares it, for the message.

        Returns:
            One message per problem.
        """
        out = []
        models = self._models / name
        if not models.is_dir():
            out.append(f"{source}: no dbt models directory dbt/models/{name}")
        elif not any(models.rglob("*.sql")):
            out.append(f"dbt/models/{name} has no .sql models")
        if name not in self._configured and select is None:
            out.append(
                f"dbt/dbt_project.yml: add models.lakehouse.{name} with +tags: [{name}] (or set dbt.select in {source})"
            )
        return out

    def tables(self) -> dict[str, str]:
        """Every table a model writes.

        Returns:
            Model file (relative to the repository) by ``<schema>.<table>``, in lower case like the catalog.
        """
        return dict(self._tables())

    def _tables(self) -> Iterator[tuple[str, str]]:
        declared = {
            model["name"]: model.get("config") or {}
            for path in sorted([*self._models.rglob("*.yml"), *self._models.rglob("*.yaml")])
            for model in read_yaml(path).get("models") or []
        }
        for path in sorted(self._models.rglob("*.sql")):
            relative = path.relative_to(self._models)
            # Later wins, as in dbt: project file, then the properties file, then the model itself.
            settings = {**self._from_project(relative.parts[:-1]), **declared.get(path.stem, {}), **_inline(path)}
            schema = settings.get("schema", "silver")  # the fallback schema in dbt/profiles.yml
            table = settings.get("alias", path.stem)
            yield f"{schema}.{table}".lower(), f"dbt/models/{relative}"

    def _from_project(self, directories: tuple[str, ...]) -> dict[str, Any]:
        found: dict[str, Any] = {}
        node: Any = self._configured
        for name in (None, *directories):
            node = node if name is None else node.get(name)
            if not isinstance(node, dict):
                break
            found |= {key: node[f"+{key}"] for key in ("schema", "alias") if f"+{key}" in node}
        return found


def _inline(path: Path) -> dict[str, str]:
    block = _CONFIG_BLOCK.search(path.read_text(encoding="utf-8"))
    pairs = re.findall(r"""\b(schema|alias)\s*=\s*['"]([^'"]+)['"]""", block[1]) if block else []
    return dict(pairs)
