"""Checks for ``streaming/*`` stream definitions."""

import json
import re
from pathlib import Path

from pydantic import ValidationError

from lakehouse.checks.base import Check, Finding, RepoContext, describe
from lakehouse.checks.dbt import DbtProject
from lakehouse.models.avro import AvroSchema
from lakehouse.models.stream import LINEAGE_COLUMNS, MODEL_FILE, SILVER_FILE, StreamSpec

# Table maintenance cleans the warehouse, so job state must never be there.
# Row-level work only: anything else needs state or a design the runner does not provide (docs/streaming.md, S6).
_NOT_ROW_LEVEL = re.compile(
    r"\b(JOIN|GROUP\s+BY|ORDER\s+BY|DISTINCT|OVER|UNION|INTERSECT|EXCEPT|HAVING|LIMIT|MATCH_RECOGNIZE)\b", re.IGNORECASE
)
_STATE_URL = re.compile(r"^\s*stateUrl:\s*\w+://[^/\s]+/flink$", re.MULTILINE)


class StreamCheck(Check):
    """Streams parse, declare a usable schema (S7), keep their lineage (S9) and are their tables' only writer (S1)."""

    name = "streams"

    def run(self, ctx: RepoContext) -> list[Finding]:
        """Validate every stream definition and the profiles that run them."""
        out: list[Finding] = []
        dbt = DbtProject(ctx.root)
        # Catalog grants are per namespace, so this is all that keeps a stream out of dbt's silver tables.
        writers = {table: f"dbt ({model})" for table, model in dbt.tables().items()}
        contracts: dict[str, tuple[str, object]] = {}  # topic -> the stream that declared its schema, and the schema
        # Airbyte names its tables bronze.<pipeline>_<stream>.
        pipelines = [path.parent.name for path in ctx.pipeline_files()]
        for path in sorted((ctx.root / "streaming").glob("*/stream.yaml")):
            rel = path.relative_to(ctx.root)
            try:
                spec = StreamSpec.from_file(path)
                schema = json.loads((path.parent / spec.source.schema_file).read_text(encoding="utf-8"))
                fields = AvroSchema.model_validate(schema)
            except ValidationError as e:
                out.append(self.finding(f"{rel}: {describe(e)}"))
                continue
            except (ValueError, KeyError, OSError) as e:
                out.append(self.finding(f"{rel}: {e}"))
                continue
            out += [self.finding(f"{rel}: {problem}") for problem in _model_problems(path.parent / MODEL_FILE)]
            out += [self.finding(f"{rel}: {problem}") for problem in _silver_problems(path.parent, spec, fields)]
            for table in spec.tables:
                if table in writers:
                    out.append(self.finding(f"{rel}: {table} is already written by {writers[table]}"))
                writers[table] = f"stream {spec.name}"
            if spec.dbt:
                out += [self.finding(problem) for problem in dbt.problems(spec.name, spec.dbt.select, str(rel))]
                if spec.name in pipelines:
                    out.append(self.finding(f"{rel}: pipeline {spec.name} has the same name, so they share dbt models"))
            owner, declared = contracts.setdefault(spec.source.topic, (spec.name, schema))
            if declared != schema:
                out.append(self.finding(f"{rel}: {owner} declares another schema for topic {spec.source.topic}"))
            for pipeline in pipelines:
                if spec.sink.table.startswith(f"bronze.{pipeline}_"):
                    out.append(self.finding(f"{rel}: {spec.sink.table} belongs to pipeline {pipeline} (Airbyte)"))
        for profile, content in ctx.profiles.items():
            for job in content.streaming.jobs:
                if not (ctx.root / "streaming" / job / "stream.yaml").is_file():
                    out.append(self.finding(f"profiles/{profile}/profile.yaml: no stream streaming/{job}"))
        return out


class StreamStateCheck(Check):
    """Every storage backend keeps job state in ``flink/``, outside the warehouse (S4)."""

    name = "stream-state"

    def run(self, ctx: RepoContext) -> list[Finding]:
        """Look at the state location each backend sets; the chart adds the stream's name to it."""
        return [
            self.finding(f"{path.relative_to(ctx.root)}: storage.stateUrl must end in /flink")
            for path in sorted((ctx.root / "backends/storage").glob("*/stream-jobs.yaml.gotmpl"))
            if not _STATE_URL.search(_blank_templates(path.read_text(encoding="utf-8")))
        ]


def _blank_templates(text: str) -> str:
    return re.sub(r"{{.*?}}", "X", text)


def _model_problems(path: Path) -> list[str]:
    if not path.is_file():
        return [f"no {MODEL_FILE} next to it"]
    sql = _code(path)
    missing = [name for name in LINEAGE_COLUMNS if not re.search(rf"\b{name}\b", sql)]
    return [f"{MODEL_FILE} must select {', '.join(missing)}"] if missing else []


def _code(path: Path) -> str:
    """The SQL without comments and string literals."""
    return re.sub(r"'[^']*'", "''", re.sub(r"--.*", "", path.read_text(encoding="utf-8")))


def _silver_problems(directory: Path, spec: StreamSpec, schema: AvroSchema) -> list[str]:
    path = directory / SILVER_FILE
    if spec.silver is None:
        return [f"{SILVER_FILE} is never run: declare silver.table"] if path.exists() else []
    if not path.is_file():
        return [f"no {SILVER_FILE} next to it"]
    out = []
    sql = _code(path)
    if found := sorted({re.sub(r"\s+", " ", word).upper() for word in _NOT_ROW_LEVEL.findall(sql)}):
        out.append(f"{SILVER_FILE} may only do row-level work, not {', '.join(found)}")
    view = spec.silver.source_view
    if {name.strip("`").lower() for name in re.findall(r"\bFROM\s+([\w.`]+)", sql, re.IGNORECASE)} != {view}:
        out.append(f"{SILVER_FILE} must read {view}, and nothing else")
    required = {field.name for field in schema.fields if not field.optional}
    # NULL keys would all count as one event.
    if spec.silver.deduplicate and (bad := [key for key in spec.silver.deduplicate.key if key not in required]):
        out.append(f"silver.deduplicate.key: {', '.join(bad)} must be a schema field that is never null")
    return out
