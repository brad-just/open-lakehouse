"""Loading and templating of benchmark queries."""

from dataclasses import dataclass
from pathlib import Path

from lakehouse.bench.engine import CATALOG
from lakehouse.models.bench import QuerySource


@dataclass(frozen=True, slots=True)
class Query:
    """One benchmark query.

    Attributes:
        id: Query id (file stem, or ``qNN`` for one-query-per-line files).
        sql: Fully substituted SQL without a trailing semicolon.
    """

    id: str
    sql: str


def substitute(sql: str, schema: str, scale_factor: float) -> str:
    """Fill the placeholders of the upstream Trino queries.

    Args:
        sql: Query text containing ``${database}``, ``${schema}``, ``${prefix}`` and ``${scale}``.
        schema: Schema the benchmark tables live in.
        scale_factor: Scale factor substituted for ``${scale}``.

    Returns:
        The query with placeholders replaced.
    """
    return (
        sql.replace("${database}", CATALOG)
        .replace("${schema}", schema)
        .replace("${prefix}", "")
        .replace("${scale}", repr(float(scale_factor)))
    )


def load_queries(source: QuerySource, queries_dir: Path, schema: str, scale_factor: float) -> list[Query]:
    """Read a suite's queries.

    Args:
        source: Where the queries are.
        queries_dir: Root directory of the fetched queries.
        schema: Schema the benchmark tables live in.
        scale_factor: Scale factor for ``${scale}``.

    Returns:
        The queries, in file-name (or line) order.

    Raises:
        ValueError: If the source names neither a directory nor a file.
    """
    if source.dir:
        files = sorted((queries_dir / source.dir).glob(source.pattern))
        return [
            Query(p.stem, substitute(p.read_text(encoding="utf-8").strip().rstrip(";"), schema, scale_factor))
            for p in files
        ]
    if source.file:
        lines = [ln.strip().rstrip(";") for ln in (queries_dir / source.file).read_text(encoding="utf-8").splitlines()]
        return [Query(f"q{i:02d}", ln) for i, ln in enumerate(x for x in lines if x)]
    raise ValueError("query source needs `dir` or `file`")
