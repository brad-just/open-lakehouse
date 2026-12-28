#!/usr/bin/env bash
# Format Python (Black) and JSON. `scripts/fmt.sh --check` only reports (used by CI and `make lint`).
set -euo pipefail
cd "$(dirname "$0")/.."
mode=${1:-}
uv run --quiet black ${mode:+--check --diff --quiet} .
uv run --quiet --no-dev python scripts/fmt-json.py ${mode:+"$mode"}
