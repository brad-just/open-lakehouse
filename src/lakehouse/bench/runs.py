"""Suite run strategies: what a runner does once data is loaded."""

import time
from abc import ABC, abstractmethod
from concurrent.futures import ThreadPoolExecutor

from lakehouse.bench.engine import CATALOG, QueryEngine, Timing
from lakehouse.bench.loaders import tpc_schema
from lakehouse.bench.queries import Query
from lakehouse.models import QueryResult


def timed(engine: QueryEngine, sql: str, schema: str | None) -> Timing:
    """Run one statement and time it; failures are recorded, never raised, so a suite keeps going.

    Args:
        engine: Engine to run on.
        sql: Statement.
        schema: Default schema.

    Returns:
        Duration and the (truncated) error, if any.
    """
    start = time.time()
    try:
        engine.execute(sql, schema)
        return Timing(time.time() - start)
    except Exception as e:  # noqa: BLE001 - any engine error is a result, not a crash
        return Timing(time.time() - start, str(e)[:300])


class SuiteRun(ABC):
    """One way of exercising an engine and turning it into query results."""

    @abstractmethod
    def run(self, engine: QueryEngine, schema: str, runs: int) -> list[QueryResult]:
        """Execute the suite.

        Args:
            engine: Engine to drive.
            schema: Schema with the loaded tables.
            runs: Repetitions per query.

        Returns:
            One result per query (or per concurrency level).
        """


class SequentialRun(SuiteRun):
    """Run each query ``runs`` times, one at a time, stopping a query at its first error."""

    def __init__(self, queries: list[Query]) -> None:
        """Create the run.

        Args:
            queries: Queries to execute.
        """
        self._queries = queries

    def run(self, engine: QueryEngine, schema: str, runs: int) -> list[QueryResult]:
        """Time every query (see ``SuiteRun.run``)."""
        results = []
        for q in self._queries:
            seconds: list[float] = []
            error: str | None = None
            for _ in range(runs):
                t = timed(engine, q.sql, schema)
                seconds.append(t.seconds)
                error = error or t.error
                if t.error:
                    break
            results.append(QueryResult(id=q.id, runs=seconds, error=error))
        return results


class ConcurrentRun(SuiteRun):
    """Throughput and latency with N concurrent clients, one result per client count."""

    def __init__(self, queries: list[Query], levels: list[int]) -> None:
        """Create the run.

        Args:
            queries: Query mix each client works through.
            levels: Client counts to test.
        """
        self._queries = queries
        self._levels = levels

    def run(self, engine: QueryEngine, schema: str, runs: int) -> list[QueryResult]:
        """Run the mix at every concurrency level (see ``SuiteRun.run``)."""
        results = []
        for clients in self._levels:
            work = [q.sql for q in self._queries] * max(1, runs)
            start = time.time()
            with ThreadPoolExecutor(max_workers=clients) as pool:
                latencies = [t.seconds for t in pool.map(lambda sql: timed(engine, sql, schema), work)]
            wall = time.time() - start
            results.append(
                QueryResult(
                    id=f"clients_{clients}",
                    runs=latencies,
                    wall_seconds=wall,
                    qps=len(work) / wall,
                    p95=sorted(latencies)[int(0.95 * (len(latencies) - 1))],
                )
            )
        return results


class IcebergWriteRun(SuiteRun):
    """Write-path benchmark: CTAS, repeated INSERT and OPTIMIZE of TPC-H ``lineitem`` into Iceberg."""

    def __init__(self, scale_factor: float) -> None:
        """Create the run.

        Args:
            scale_factor: TPC-H scale factor of the source table.
        """
        self._source = f"tpch.{tpc_schema(scale_factor)}.lineitem"

    def run(self, engine: QueryEngine, schema: str, runs: int) -> list[QueryResult]:
        """Run the write statements (see ``SuiteRun.run``)."""
        table = f"{CATALOG}.{schema}.li"
        engine.execute(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")
        engine.execute(f"DROP TABLE IF EXISTS {table}")
        ctas = timed(engine, f"CREATE TABLE {table} AS SELECT * FROM {self._source}", None)
        inserts = [
            timed(engine, f"INSERT INTO {table} SELECT * FROM {self._source}", None).seconds for _ in range(runs)
        ]
        optimize = timed(engine, f"ALTER TABLE {table} EXECUTE optimize", None)
        return [
            QueryResult(id="ctas_lineitem", runs=[ctas.seconds], error=ctas.error),
            QueryResult(id="insert_lineitem", runs=inserts),
            QueryResult(id="optimize", runs=[optimize.seconds], error=optimize.error),
        ]
