"""Checks for ``streaming/*`` stream definitions."""

import json

from pydantic import ValidationError

from lakehouse.checks.base import Check, Finding, RepoContext, describe
from lakehouse.models.stream import MODEL_FILE, StreamSpec
from lakehouse.streaming.avro import columns


class StreamCheck(Check):
    """Streams parse, have a usable schema and model, and nothing else writes their table (rule S1)."""

    name = "streams"

    def run(self, ctx: RepoContext) -> list[Finding]:
        """Validate every stream definition."""
        out: list[Finding] = []
        writers: dict[str, str] = {}
        # Airbyte names its tables bronze.<pipeline>_<stream>. dbt writes only silver and gold, which no stream may.
        pipelines = [path.parent.name for path in ctx.pipeline_files()]
        for path in sorted((ctx.root / "streaming").glob("*/stream.yaml")):
            rel = path.relative_to(ctx.root)
            try:
                spec = StreamSpec.from_file(path)
                columns(json.loads((path.parent / spec.source.schema_file).read_text(encoding="utf-8")))
            except ValidationError as e:
                out.append(self.finding(f"{rel}: {describe(e)}"))
                continue
            except (ValueError, KeyError, OSError) as e:
                out.append(self.finding(f"{rel}: {e}"))
                continue
            if not (path.parent / MODEL_FILE).is_file():
                out.append(self.finding(f"{rel}: no {MODEL_FILE} next to it"))
            if spec.sink.table in writers:
                out.append(self.finding(f"{rel}: {spec.sink.table} is already written by {writers[spec.sink.table]}"))
            writers[spec.sink.table] = spec.name
            for pipeline in pipelines:
                if spec.sink.table.startswith(f"bronze.{pipeline}_"):
                    out.append(self.finding(f"{rel}: {spec.sink.table} belongs to pipeline {pipeline} (Airbyte)"))
        return out
