#!/usr/bin/env bash
# Format Python (Black) and JSON. `scripts/fmt.sh --check` only reports (used by CI and `make lint`).
set -euo pipefail
cd "$(dirname "$0")/.."
mode=${1:-}
files=$(git ls-files '*.py')
# shellcheck disable=SC2086
uv run --quiet --no-project --with black==26.12.0 black ${mode:+--check --diff --quiet} $files
scripts/py scripts/fmt-json.py $mode
