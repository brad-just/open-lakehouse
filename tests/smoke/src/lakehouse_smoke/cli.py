"""`uv run lakehouse-smoke [--profile local] [--wait 600] [pytest args...]`"""

import argparse
import os
import sys


def main() -> None:
    ap = argparse.ArgumentParser(description="open-lakehouse startup smoke tests")
    ap.add_argument("--profile", default=os.environ.get("SMOKE_PROFILE", "local"))
    ap.add_argument(
        "--wait",
        type=int,
        default=int(os.environ.get("SMOKE_WAIT", 180)),
        help="seconds each check may retry while components finish starting",
    )
    ap.add_argument("--mode", choices=["local", "incluster"], default=os.environ.get("SMOKE_MODE", "local"))
    ap.add_argument("--fast", action="store_true", help="skip flows that run Spark jobs or Airbyte syncs")
    ap.add_argument("--report", default="smoke-report", help="write <report>.xml (JUnit)")
    a, rest = ap.parse_known_args()
    os.environ.update(SMOKE_PROFILE=a.profile, SMOKE_WAIT=str(a.wait), SMOKE_MODE=a.mode)
    from pathlib import Path

    import pytest

    args = [str(Path(__file__).resolve().parents[2] / "tests"), f"--junitxml={a.report}.xml"]
    if a.fast:
        args += ["-m", "not slow"]
    sys.exit(pytest.main(args + rest))
