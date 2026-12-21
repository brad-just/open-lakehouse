"""Summarise and validate benchmark result files."""

import statistics
from pathlib import Path

from lakehouse.models import BenchResult


def validate_file(path: Path) -> BenchResult:
    """Parse one result file.

    Args:
        path: JSON result file.

    Returns:
        The validated result.

    Raises:
        pydantic.ValidationError: If the file does not match the result format.
    """
    return BenchResult.model_validate_json(path.read_text(encoding="utf-8"))


def summarize(directory: Path) -> str:
    """Render a Markdown table of every result in a directory.

    Args:
        directory: Directory containing ``*.json`` results.

    Returns:
        The table, one row per file.
    """
    lines = [
        "| suite | engine | sf | profile | storage | queries | failed | total median (s) |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for path in sorted(directory.glob("*.json")):
        r = validate_file(path)
        failed = sum(1 for q in r.queries if q.error)
        total = sum(statistics.median(q.runs) for q in r.queries if q.runs and not q.error)
        lines.append(
            f"| {r.suite} | {r.engine} | {r.scale_factor} | {r.environment.profile} | "
            f"{r.environment.storage_backend} | {len(r.queries)} | {failed} | {total:.2f} |"
        )
    return "\n".join(lines)
