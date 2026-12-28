"""Checks for ``pipelines/*`` and their dbt models."""

from pydantic import ValidationError

from lakehouse.checks.base import Check, Finding, RepoContext, describe
from lakehouse.models import PipelineSpec
from lakehouse.models.yamlio import read_yaml


class PipelineCheck(Check):
    """Pipelines parse, and each has dbt models and a tagged block in ``dbt/dbt_project.yml``."""

    name = "pipelines"

    def run(self, ctx: RepoContext) -> list[Finding]:
        """Validate every pipeline definition and its dbt wiring."""
        out: list[Finding] = []
        project_file = ctx.root / "dbt" / "dbt_project.yml"
        project = read_yaml(project_file) if project_file.is_file() else {}
        configured = (project.get("models") or {}).get("lakehouse") or {}
        for path in ctx.pipeline_files():
            rel = path.relative_to(ctx.root)
            try:
                spec = PipelineSpec.from_file(path)
            except (ValidationError, ValueError) as e:
                out.append(self.finding(f"{rel}: {describe(e) if isinstance(e, ValidationError) else e}"))
                continue
            models = ctx.root / "dbt" / "models" / spec.name
            if not models.is_dir():
                out.append(self.finding(f"{rel}: no dbt models directory dbt/models/{spec.name}"))
            elif not any(models.rglob("*.sql")):
                out.append(self.finding(f"dbt/models/{spec.name} has no .sql models"))
            if spec.name not in configured and spec.dbt.select is None:
                out.append(
                    self.finding(
                        f"dbt/dbt_project.yml: add models.lakehouse.{spec.name} with +tags: [{spec.name}] "
                        f"(or set dbt.select in {rel})"
                    )
                )
        return out
