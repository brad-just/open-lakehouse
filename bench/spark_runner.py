#!/usr/bin/env python3
"""Spark-engine benchmark runner, submitted as a SparkApplication (see ``bench/k8s/spark-job.yaml.tmpl``).

Reads the same query set as the Trino runner against tables already loaded by a Trino run (``--skip-load`` semantics).
Spark SQL differs from Trino SQL: failing queries are recorded with ``error``, never fatal.

This file deliberately uses only the standard library and PySpark: it runs in the Spark image, which has neither
pydantic nor the ``lakehouse`` package. The result is validated on the host by ``lakehouse.models.BenchResult``
(``bench/run.sh``), so both engines share one result format.

Usage: ``spark_runner.py <suite> <scale factor> <profile>``
"""

from __future__ import annotations

import datetime
import json
import os
import re
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

QUERIES_ROOT = Path("/opt/queries")


def target_schema(suite: str, scale_factor: str) -> str:
    """Name of the Iceberg schema a Trino run loaded the tables into.

    Must match ``lakehouse.bench.runner.target_schema``, which formats the scale factor as a float (``1`` becomes
    ``1.0``); a unit test keeps the two in step. Duplicated because this file cannot import the ``lakehouse`` package.

    Args:
        suite: Suite name.
        scale_factor: Scale factor as typed on the command line.

    Returns:
        The schema name, for example ``bench_tpch_sf1_0``.
    """
    return f"bench_{suite.replace('-', '_')}_sf{str(float(scale_factor)).replace('.', '_')}"


class TrinoToSparkTranslator:
    """Minimal Trino to Spark SQL dialect translation for the upstream benchmark queries."""

    def __init__(self, schema: str, scale_factor: str) -> None:
        """Create a translator.

        Args:
            schema: Iceberg schema holding the benchmark tables.
            scale_factor: Scale factor text, spelled as in the Trino load (for example ``1.0``).
        """
        self._schema = schema
        self._scale = repr(float(scale_factor))

    def translate(self, sql: str) -> str:
        """Fill the templated placeholders and convert Trino-only syntax.

        Args:
            sql: Query as shipped upstream (Trino dialect with ``${...}`` placeholders).

        Returns:
            Spark SQL.
        """
        # Upstream quirk: aliases such as "${database}.${schema}.itemrevenue" are bare names, not tables.
        sql = re.sub(r'"\$\{database\}\.\$\{schema\}\.(\w+)"', r"\1", sql)
        # [\"]${database}[\"].${schema}.${prefix}table (quotes optional) -> lakehouse.<schema>.table
        sql = re.sub(
            r'"?\$\{database\}"?\."?\$\{schema\}"?\."?(?:\$\{prefix\})?(\w+)"?', rf"lakehouse.{self._schema}.\1", sql
        )
        sql = sql.replace("${scale}", self._scale)
        sql = re.sub(r'"([^"]+)"', r"`\1`", sql)  # "ident" -> `ident`
        sql = re.sub(r"DECIMAL\s+'(-?[\d.]+)'", r"\1BD", sql)  # DECIMAL '0.9' -> 0.9BD
        return re.sub(r"OFFSET\s+(\d+)\s+LIMIT\s+(\d+)", r"LIMIT \2 OFFSET \1", sql, flags=re.I)  # Spark's order


@dataclass(frozen=True)
class QueryRecord:
    """Timings for one query: ``runs`` are seconds of each successful run, ``error`` the first failure."""

    id: str
    runs: list[float]
    error: str | None = None

    def as_dict(self) -> dict[str, Any]:
        """Serialise in the benchmark result format."""
        out: dict[str, Any] = {"id": self.id, "runs": self.runs}
        if self.error:
            out["error"] = self.error
        return out


def load_queries(suite: str) -> list[tuple[str, str]]:
    """Read a suite's queries from the fetched query directory.

    Args:
        suite: Suite name (a directory under ``/opt/queries``).

    Returns:
        ``(query id, text)`` pairs; one-query-per-line files (ClickBench) are numbered ``q00``, ``q01``, ...
    """
    root = QUERIES_ROOT / suite
    single = root / "queries.sql"
    if single.exists():
        lines = [ln.strip().rstrip(";") for ln in single.read_text(encoding="utf-8").splitlines() if ln.strip()]
        return [(f"q{i:02d}", ln) for i, ln in enumerate(lines)]
    return [(p.stem, p.read_text(encoding="utf-8").strip().rstrip(";")) for p in sorted(root.glob("q*.sql"))]


class SparkBenchRun:
    """Runs a suite's queries on a Spark session."""

    def __init__(self, spark: Any, translator: TrinoToSparkTranslator, runs: int, only: re.Pattern[str]) -> None:
        """Create the run.

        Args:
            spark: A ``SparkSession``.
            translator: Dialect translator.
            runs: Repetitions per query.
            only: Only queries whose id matches this pattern are run (debugging aid).
        """
        self._spark = spark
        self._translator = translator
        self._runs = runs
        self._only = only

    def _time(self, query_id: str, text: str) -> QueryRecord:
        sql = self._translator.translate(text)
        seconds: list[float] = []
        for _ in range(self._runs):
            start = time.time()
            try:
                self._spark.sql(sql).collect()
            except Exception as e:  # noqa: BLE001 - failures are recorded, not fatal
                return QueryRecord(query_id, seconds, str(e)[:300])
            seconds.append(time.time() - start)
        return QueryRecord(query_id, seconds)

    def run(self, queries: list[tuple[str, str]]) -> list[QueryRecord]:
        """Time every selected query.

        Args:
            queries: ``(id, text)`` pairs.

        Returns:
            One record per query.
        """
        return [self._time(qid, text) for qid, text in queries if self._only.search(qid)]


def main(argv: list[str]) -> int:
    """Run the suite and print the result between ``RESULT_JSON_BEGIN``/``END`` markers.

    Args:
        argv: ``[suite, scale factor, profile]``.

    Returns:
        Process exit code.
    """
    from pyspark.sql import SparkSession  # only available in the Spark image

    suite, sf, profile = argv
    schema = target_schema(suite, sf)
    builder = SparkSession.builder.appName(f"bench-{suite}")
    # The catalog's OAuth credential comes from the environment so it never appears in the SparkApplication spec.
    builder = builder.config("spark.sql.catalog.lakehouse.credential", os.environ["CATALOG_CREDENTIAL"])
    builder = builder.config("spark.sql.catalog.lakehouse.scope", os.environ["CATALOG_SCOPE"])
    spark = builder.getOrCreate()
    spark.sql(f"USE lakehouse.{schema}")
    run = SparkBenchRun(
        spark,
        TrinoToSparkTranslator(schema, sf),
        int(os.environ.get("BENCH_RUNS") or 3),
        re.compile(os.environ.get("BENCH_ONLY") or ".*"),
    )
    records = run.run(load_queries(suite))
    result = {
        "schema_version": 1,
        "suite": suite,
        "engine": "spark",
        "scale_factor": float(sf),
        "started_at": datetime.datetime.now(datetime.timezone.utc).isoformat().replace("+00:00", "Z"),
        "environment": {
            "profile": profile,
            "storage_backend": os.environ.get("BENCH_STORAGE_BACKEND", "unknown"),
            "postgres_backend": os.environ.get("BENCH_POSTGRES_BACKEND", "unknown"),
        },
        "queries": [r.as_dict() for r in records],
    }
    print("RESULT_JSON_BEGIN")
    print(json.dumps(result, indent=1))
    print("RESULT_JSON_END")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
