import importlib.util
import sys
from pathlib import Path

import pytest

from lakehouse.bench.config import BenchSettings
from lakehouse.bench.engine import QueryEngine
from lakehouse.bench.loaders import DataLoader, tpc_schema
from lakehouse.bench.queries import load_queries, substitute
from lakehouse.bench.runner import BenchRunner, target_schema
from lakehouse.bench.runs import ConcurrentRun, SequentialRun, timed
from lakehouse.models import SuiteSpec
from lakehouse.models.bench import QuerySource


class FakeEngine(QueryEngine):
    name = "trino"

    def __init__(self, fail_on: str | None = None) -> None:
        self.statements: list[str] = []
        self._fail_on = fail_on

    def execute(self, sql: str, schema: str | None = None) -> list[tuple[object, ...]]:
        self.statements.append(sql)
        if self._fail_on and self._fail_on in sql:
            raise RuntimeError("boom")
        return []


class RecordingLoader(DataLoader):
    def __init__(self) -> None:
        self.loaded: list[str] = []

    def load(self, suite: SuiteSpec, scale_factor: float, target_schema: str) -> None:
        self.loaded.append(target_schema)


def test_substitute_and_schema_names() -> None:
    sql = 'select * from "${database}"."${schema}"."${prefix}orders" where s = ${scale}'
    assert substitute(sql, "s1", 1) == 'select * from "iceberg"."s1"."orders" where s = 1.0'
    assert target_schema("iceberg-write", 0.01) == "bench_iceberg_write_sf0_01"
    assert tpc_schema(0.01) == "tiny" and tpc_schema(10) == "sf10"


def test_load_queries_from_dir_and_file(tmp_path: Path) -> None:
    (tmp_path / "tpch").mkdir()
    (tmp_path / "tpch/q02.sql").write_text("select 2;\n")
    (tmp_path / "tpch/q01.sql").write_text("select ${scale};")
    got = load_queries(QuerySource(dir="tpch", pattern="q*.sql"), tmp_path, "s", 1)
    assert [(q.id, q.sql) for q in got] == [("q01", "select 1.0"), ("q02", "select 2")]
    (tmp_path / "hits.sql").write_text("select 1;\n\nselect 2;\n")
    assert [q.id for q in load_queries(QuerySource(file="hits.sql"), tmp_path, "s", 1)] == ["q00", "q01"]


def test_timed_records_errors_without_raising() -> None:
    t = timed(FakeEngine(fail_on="bad"), "select bad", None)
    assert t.error == "boom"


def test_sequential_run_stops_a_query_at_its_first_error() -> None:
    from lakehouse.bench.queries import Query

    engine = FakeEngine(fail_on="bad")
    results = SequentialRun([Query("ok", "select 1"), Query("bad", "select bad")]).run(engine, "s", runs=3)
    assert len(results[0].runs) == 3 and results[0].error is None
    assert len(results[1].runs) == 1 and results[1].error == "boom"


def test_concurrent_run_reports_one_result_per_level() -> None:
    from lakehouse.bench.queries import Query

    results = ConcurrentRun([Query("a", "select 1")], [1, 2]).run(FakeEngine(), "s", runs=2)
    assert [r.id for r in results] == ["clients_1", "clients_2"]
    assert all(r.qps and r.p95 is not None for r in results)


def test_runner_loads_then_runs_and_builds_a_valid_result(tmp_path: Path) -> None:
    (tmp_path / "q").mkdir()
    (tmp_path / "q/q01.sql").write_text("select 1")
    suite = SuiteSpec(name="tpch", loader="trino-connector", queries=QuerySource(dir="q", pattern="q*.sql"), runs=2)
    loader = RecordingLoader()
    engine = FakeEngine()
    runner = BenchRunner(engine, BenchSettings(queries_dir=tmp_path), {"trino-connector": loader})
    result = runner.run(suite, 0.01, "local")
    assert loader.loaded == ["bench_tpch_sf0_01"]
    assert result.queries[0].runs and len(result.queries[0].runs) == 2
    skipped = BenchRunner(engine, BenchSettings(queries_dir=tmp_path), {"trino-connector": loader})
    skipped.run(suite, 0.01, "local", skip_load=True)
    assert len(loader.loaded) == 1


_SUITE_FILES = sorted(Path(__file__).resolve().parents[2].glob("bench/suites/*/suite.yaml"))


@pytest.mark.parametrize("path", _SUITE_FILES, ids=lambda p: p.parent.name)
def test_every_shipped_suite_definition_parses(path: Path) -> None:
    """Each committed suite.yaml must validate, or its bench Job fails only after it is already running."""
    assert SuiteSpec.from_file(path).name == path.parent.name


@pytest.mark.parametrize("scale", ["1", "1.0", "0.01", "10"])
def test_spark_runner_schema_matches_trino_loader(scale: str) -> None:
    """The Spark runner must read the schema the Trino runner wrote, whatever way the scale factor is spelled."""
    path = Path(__file__).resolve().parents[2] / "bench" / "spark_runner.py"
    spec = importlib.util.spec_from_file_location("spark_runner", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # dataclasses look the module up by name
    spec.loader.exec_module(module)
    for suite in ("tpch", "iceberg-write"):
        assert module.target_schema(suite, scale) == target_schema(suite, float(scale))
