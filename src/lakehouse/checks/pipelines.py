"""Checks for ``pipelines/*`` and their dbt models."""

from pydantic import ValidationError

from lakehouse.checks.base import Check, Finding, RepoContext, describe
from lakehouse.checks.dbt import DbtProject
from lakehouse.models import PipelineSpec


class PipelineCheck(Check):
    """Pipelines parse, and each has dbt models and a tagged block in ``dbt/dbt_project.yml``."""

    name = "pipelines"

    def run(self, ctx: RepoContext) -> list[Finding]:
        """Validate every pipeline definition and its dbt wiring."""
        out: list[Finding] = []
        dbt = DbtProject(ctx.root)
        for path in ctx.pipeline_files():
            rel = path.relative_to(ctx.root)
            try:
                spec = PipelineSpec.from_file(path)
            except (ValidationError, ValueError) as e:
                out.append(self.finding(f"{rel}: {describe(e) if isinstance(e, ValidationError) else e}"))
                continue
            out += [self.finding(problem) for problem in dbt.problems(spec.name, spec.dbt.select, str(rel))]
        return out
