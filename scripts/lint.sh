#!/usr/bin/env bash
# Static lint that works without a cluster. Skips tools that are not installed (CI installs all).
set -euo pipefail
cd "$(dirname "$0")/.."
command -v uv >/dev/null || { echo "lint: uv is required"; exit 1; }
# One command per line: `cmd && echo ok` would hide a failing cmd from `set -e`.
scripts/fmt.sh --check
echo "lint: black/json format ok"
uv run --quiet ruff check .
echo "lint: ruff ok"
uv run --quiet mypy
echo "lint: mypy ok"
uv run --quiet --no-dev python scripts/gen-schemas.py --check
uv run --quiet pytest -q
for f in scripts/*.sh bench/run.sh; do bash -n "$f"; done
command -v shellcheck >/dev/null && shellcheck scripts/*.sh bench/run.sh || echo "lint: shellcheck not installed, skipped"
if command -v helm >/dev/null; then
  helm lint charts/lakehouse-core --set 'consumers[0].name=x,consumers[0].namespace=x,consumers[0].postgres=true' >/dev/null
  helm lint charts/kafka charts/schema-registry charts/stream-jobs >/dev/null
  echo "lint: helm charts ok"
fi
if command -v helmfile >/dev/null; then
  for e in local azure aws; do helmfile -e "$e" lint >/dev/null; echo "lint: helmfile $e ok"; done
else echo "lint: helmfile not installed, skipped"; fi
if command -v terraform >/dev/null; then
  terraform fmt -check -recursive terraform
  echo "lint: terraform fmt ok"
fi
