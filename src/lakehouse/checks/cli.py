"""Command line entry point: ``python -m lakehouse.checks``."""

import sys
from pathlib import Path

from lakehouse.checks.base import RepoContext
from lakehouse.checks.suite import run_checks


def main(root: Path | None = None) -> int:
    """Run all checks and print the result.

    Args:
        root: Repository root; defaults to the current directory.

    Returns:
        Process exit code: 0 when everything passes.
    """
    ctx = RepoContext((root or Path.cwd()).resolve())
    findings = run_checks(ctx)
    if findings:
        print("validate: FAILED", file=sys.stderr)
        for f in findings:
            print(f"  - [{f.check}] {f.message}", file=sys.stderr)
        return 1
    registry = ctx.registry
    print(f"validate: ok ({len(registry.components) if registry else 0} components, {len(ctx.pipelines())} pipelines)")
    return 0
