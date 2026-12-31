"""Checks for ``streaming/*`` stream definitions."""

import json
import re
from pathlib import Path

from pydantic import ValidationError

from lakehouse.checks.base import Check, Finding, RepoContext, describe
from lakehouse.models.stream import LINEAGE_COLUMNS, MODEL_FILE, StreamSpec
from lakehouse.streaming.avro import columns

# Table maintenance cleans the warehouse, so job state must never be there.
_STATE_URL = re.compile(r"^\s*stateUrl:\s*\w+://[^/\s]+/flink$", re.MULTILINE)


class StreamCheck(Check):
    """Streams parse, declare a usable schema (S7), keep their lineage (S9) and nothing else writes their table (S1)."""

    name = "streams"

    def run(self, ctx: RepoContext) -> list[Finding]:
        """Validate every stream definition and the profiles that run them."""
        out: list[Finding] = []
        writers: dict[str, str] = {}
        contracts: dict[str, tuple[str, object]] = {}  # topic -> the stream that declared its schema, and the schema
        # Airbyte names its tables bronze.<pipeline>_<stream>. dbt writes only silver and gold, which no stream may.
        pipelines = [path.parent.name for path in ctx.pipeline_files()]
        for path in sorted((ctx.root / "streaming").glob("*/stream.yaml")):
            rel = path.relative_to(ctx.root)
            try:
                spec = StreamSpec.from_file(path)
                schema = json.loads((path.parent / spec.source.schema_file).read_text(encoding="utf-8"))
                columns(schema)
            except ValidationError as e:
                out.append(self.finding(f"{rel}: {describe(e)}"))
                continue
            except (ValueError, KeyError, OSError) as e:
                out.append(self.finding(f"{rel}: {e}"))
                continue
            out += [self.finding(f"{rel}: {problem}") for problem in _model_problems(path.parent / MODEL_FILE)]
            if spec.sink.table in writers:
                out.append(self.finding(f"{rel}: {spec.sink.table} is already written by {writers[spec.sink.table]}"))
            writers[spec.sink.table] = spec.name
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
    sql = re.sub(r"--.*", "", path.read_text(encoding="utf-8"))
    missing = [name for name in LINEAGE_COLUMNS if not re.search(rf"\b{name}\b", sql)]
    return [f"{MODEL_FILE} must select {', '.join(missing)}"] if missing else []
