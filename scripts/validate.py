#!/usr/bin/env -S uv run --quiet --no-dev --project . python
"""Run the repository checks (`make validate`); the implementation lives in ``lakehouse.checks``."""

import sys
from pathlib import Path

from lakehouse.checks import main

sys.exit(main(Path(__file__).resolve().parents[1]))
