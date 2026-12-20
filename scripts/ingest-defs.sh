#!/usr/bin/env bash
# List Airbyte connector definition ids (use them as source.definition_id in pipelines/<name>/pipeline.yaml).
#   scripts/ingest-defs.sh [filter]     e.g. scripts/ingest-defs.sh postgres
set -euo pipefail
cd "$(dirname "$0")/.."
PORT=${AIRBYTE_LOCAL_PORT:-18002}
kubectl -n airbyte port-forward svc/airbyte-airbyte-server-svc "$PORT:8001" >/dev/null 2>&1 &
PF=$!; trap 'kill $PF 2>/dev/null || true' EXIT
for _ in $(seq 1 30); do curl -fs "http://localhost:$PORT/api/v1/health" >/dev/null 2>&1 && break; sleep 1; done
curl -fs -X POST "http://localhost:$PORT/api/v1/source_definitions/list" -H 'Content-Type: application/json' |
  jq -r '.sourceDefinitions[] | [.sourceDefinitionId, .name, .dockerImageTag] | @tsv' |
  { grep -i -- "${1:-}" || true; } | sort -k2 | awk -F'\t' '{printf "%s  %-40s %s\n",$1,$2,$3}'
