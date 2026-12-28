"""Command line entry points: ``lakehouse-bench`` (run a suite) and ``lakehouse-bench-report``."""

import argparse
import sys
from collections.abc import Sequence
from pathlib import Path

from lakehouse.bench.config import BenchSettings
from lakehouse.bench.engine import TrinoEngine
from lakehouse.bench.report import summarize, validate_file
from lakehouse.bench.runner import BenchRunner
from lakehouse.models import SuiteSpec

BEGIN, END = "RESULT_JSON_BEGIN", "RESULT_JSON_END"


def run_main(argv: Sequence[str] | None = None) -> int:
    """Run a suite on Trino and print the result between ``RESULT_JSON_BEGIN``/``END`` markers.

    Args:
        argv: Command line; defaults to ``sys.argv[1:]``.

    Returns:
        Process exit code.
    """
    ap = argparse.ArgumentParser(description="open-lakehouse benchmark runner (Trino engine)")
    ap.add_argument("--suite", required=True)
    ap.add_argument("--engine", default="trino", choices=["trino"])
    ap.add_argument("--sf", type=float, default=1)
    ap.add_argument("--profile", default="local")
    ap.add_argument("--runs", type=int)
    ap.add_argument("--skip-load", action="store_true")
    a = ap.parse_args(argv)
    settings = BenchSettings.from_env()
    suite = SuiteSpec.from_file(settings.suites_dir / a.suite / "suite.yaml")
    runner = BenchRunner(TrinoEngine(settings.trino_host, settings.trino_port), settings)
    result = runner.run(suite, a.sf, a.profile, runs=a.runs, skip_load=a.skip_load)
    print(BEGIN)
    print(result.model_dump_json(indent=1, exclude_none=True))
    print(END)
    return 0


def report_main(argv: Sequence[str] | None = None) -> int:
    """Summarise result files as Markdown, or validate one file.

    Args:
        argv: Command line; defaults to ``sys.argv[1:]``.

    Returns:
        Process exit code.
    """
    ap = argparse.ArgumentParser(description="Summarise or validate benchmark results")
    ap.add_argument("directory", nargs="?", default="bench/results", type=Path)
    ap.add_argument("--validate", type=Path, metavar="FILE", help="validate one result file and exit")
    a = ap.parse_args(argv)
    if a.validate:
        validate_file(a.validate)
        print(f"valid: {a.validate}")
    else:
        print(summarize(a.directory))
    return 0


if __name__ == "__main__":
    sys.exit(run_main())
