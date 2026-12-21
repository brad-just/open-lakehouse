"""Orchestrates a benchmark: load data, run the suite, assemble the result document."""

from datetime import UTC, datetime

from lakehouse.bench.config import BenchSettings
from lakehouse.bench.engine import QueryEngine
from lakehouse.bench.loaders import ClickBenchLoader, DataLoader, TrinoConnectorLoader
from lakehouse.bench.queries import load_queries
from lakehouse.bench.runs import ConcurrentRun, IcebergWriteRun, SequentialRun, SuiteRun
from lakehouse.models import BenchEnvironment, BenchResult, SuiteSpec


def target_schema(suite: str, scale_factor: float) -> str:
    """Schema the benchmark tables live in, e.g. ``bench_tpch_sf1_0``."""
    return f"bench_{suite.replace('-', '_')}_sf{str(scale_factor).replace('.', '_')}"


class BenchRunner:
    """Runs one suite on one engine."""

    def __init__(
        self, engine: QueryEngine, settings: BenchSettings, loaders: dict[str, DataLoader] | None = None
    ) -> None:
        """Create the runner.

        Args:
            engine: Engine to benchmark.
            settings: Paths and environment facts.
            loaders: Data loaders by suite ``loader`` key; defaults to the Trino connector and ClickBench loaders.
        """
        self._engine = engine
        self._settings = settings
        self._loaders = loaders or {
            "trino-connector": TrinoConnectorLoader(engine),
            "clickbench": ClickBenchLoader(settings),
        }

    def _strategy(self, suite: SuiteSpec, scale_factor: float, schema: str) -> SuiteRun:
        if suite.name == "iceberg-write":
            return IcebergWriteRun(scale_factor)
        if suite.queries is None:
            raise ValueError(f"suite {suite.name} defines no queries")
        queries = load_queries(suite.queries, self._settings.queries_dir, schema, scale_factor)
        if suite.concurrency_levels:
            return ConcurrentRun(queries, suite.concurrency_levels)
        return SequentialRun(queries)

    def run(
        self, suite: SuiteSpec, scale_factor: float, profile: str, runs: int | None = None, skip_load: bool = False
    ) -> BenchResult:
        """Run the suite.

        Args:
            suite: Suite definition.
            scale_factor: Scale factor.
            profile: Profile name recorded in the result.
            runs: Repetitions per query; defaults to the suite's.
            skip_load: Reuse tables loaded by an earlier run.

        Returns:
            The result document.
        """
        schema = target_schema(suite.name, scale_factor)
        started = datetime.now(UTC).isoformat().replace("+00:00", "Z")
        if not skip_load and suite.loader:
            self._loaders[suite.loader].load(suite, scale_factor, schema)
        results = self._strategy(suite, scale_factor, schema).run(self._engine, schema, runs or suite.runs)
        s = self._settings
        return BenchResult.model_validate(
            {
                "suite": suite.name,
                "engine": self._engine.name,
                "scale_factor": scale_factor,
                "started_at": started,
                "environment": BenchEnvironment(
                    profile=profile,
                    storage_backend=s.storage_backend,
                    postgres_backend=s.postgres_backend,
                    workers=s.trino_workers,
                ),
                "queries": results,
            }
        )
