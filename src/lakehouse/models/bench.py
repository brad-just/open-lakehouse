"""Benchmark suite definitions (``bench/suites/*/suite.yaml``) and result documents."""

from pathlib import Path
from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field

from lakehouse.models.yamlio import read_yaml

SuiteName = Literal["tpch", "tpcds", "clickbench", "iceberg-write", "concurrency"]


class QuerySource(BaseModel):
    """Where a suite's queries come from: a directory of ``.sql`` files, or one query per line in a file."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    dir: str | None = None
    pattern: str = "*.sql"
    file: str | None = None


class SuiteSpec(BaseModel):
    """A benchmark suite definition.

    Attributes:
        name: Suite name.
        description: Free text.
        loader: How data gets into Iceberg (``trino-connector`` or ``clickbench``); ``None`` for self-contained suites.
        connector_catalog: Trino catalog to copy tables from for ``trino-connector``.
        tables: Tables to copy.
        queries: Query source.
        runs: Default repetitions per query.
        concurrency_levels: Client counts for throughput suites.
    """

    model_config = ConfigDict(extra="ignore", frozen=True)

    name: str
    description: str | None = None
    loader: Literal["trino-connector", "clickbench"] | None = None
    connector_catalog: str | None = None
    tables: list[str] = Field(default_factory=list)
    queries: QuerySource | None = None
    runs: int = 3
    concurrency_levels: list[int] = Field(default_factory=list)

    @classmethod
    def from_file(cls, path: Path) -> Self:
        """Load and validate a ``suite.yaml``.

        Args:
            path: Path to the file.

        Returns:
            The validated suite.
        """
        return cls.model_validate(read_yaml(path))


class BenchEnvironment(BaseModel):
    """Where a benchmark ran."""

    model_config = ConfigDict(extra="allow", frozen=True)

    profile: str
    storage_backend: str
    postgres_backend: str
    component_versions: dict[str, str] | None = None
    workers: int | None = None


class QueryResult(BaseModel):
    """Timings for one query (or one concurrency level).

    Attributes:
        id: Query id.
        runs: Wall-clock seconds of each successful run.
        error: First error message, when a run failed.
        wall_seconds: Total wall time (concurrency suites).
        qps: Queries per second (concurrency suites).
        p95: 95th percentile latency (concurrency suites).
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str
    runs: list[float]
    error: str | None = None
    wall_seconds: float | None = None
    qps: float | None = None
    p95: float | None = None


class BenchResult(BaseModel):
    """A complete benchmark result document (``schema_version`` 1)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: Literal[1] = 1
    suite: SuiteName
    engine: Literal["trino", "spark"]
    scale_factor: float
    started_at: str
    environment: BenchEnvironment
    queries: list[QueryResult]
