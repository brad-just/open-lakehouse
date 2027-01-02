#!/usr/bin/env -S uv run --quiet --project . python
"""Write the JSON Schemas under ``schemas/`` from the pydantic models (the models are the source of truth)."""

import json
import sys
from pathlib import Path

from pydantic import BaseModel

from lakehouse.models import BenchResult, PipelineSpec, Profile, Registry, StreamSpec

ROOT = Path(__file__).resolve().parents[1]
SCHEMAS: dict[str, type[BaseModel]] = {
    "pipeline.schema.json": PipelineSpec,
    "registry.schema.json": Registry,
    "stream.schema.json": StreamSpec,
    "profile.schema.json": Profile,
    "bench-result.schema.json": BenchResult,
}


def render(model: type[BaseModel]) -> str:
    """Render a model's JSON Schema in the repo's JSON format."""
    return json.dumps(model.model_json_schema(by_alias=True), indent=2, ensure_ascii=False) + "\n"


def main(check: bool) -> int:
    """Write (or with ``check`` only compare) every schema file; returns the process exit code."""
    stale = []
    for name, model in SCHEMAS.items():
        path = ROOT / "schemas" / name
        out = render(model)
        if not path.exists() or path.read_text(encoding="utf-8") != out:
            stale.append(name)
            if not check:
                path.write_text(out, encoding="utf-8")
    if stale:
        print(("stale (run `make schemas`): " if check else "regenerated: ") + ", ".join(stale))
        return 1 if check else 0
    print("schemas: up to date")
    return 0


if __name__ == "__main__":
    sys.exit(main("--check" in sys.argv))
