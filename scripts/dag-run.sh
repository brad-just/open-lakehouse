#!/usr/bin/env bash
# Trigger an Airflow DAG and wait for it: scripts/dag-run.sh <dag_id> [timeout_seconds]
# Unpauses the DAG, prints task states, exits non-zero if the run fails. Needs the airflow component.
# Auth: with none configured the local profile accepts admin/admin; override with AIRFLOW_USER / AIRFLOW_PASSWORD.
set -euo pipefail
DAG=${1:?usage: dag-run.sh <dag_id> [timeout_seconds]}
TIMEOUT=${2:-1800}
PORT=${AIRFLOW_LOCAL_PORT:-18081}
kubectl -n airflow port-forward svc/airflow-api-server "$PORT:8080" >/dev/null 2>&1 &
PF=$!; trap 'kill $PF 2>/dev/null || true' EXIT
B=http://localhost:$PORT
for _ in $(seq 1 30); do curl -fs "$B/api/v2/monitor/health" >/dev/null 2>&1 && break; sleep 1; done
TOKEN=$(curl -fs "$B/auth/token" -H 'Content-Type: application/json' \
  -d "{\"username\":\"${AIRFLOW_USER:-admin}\",\"password\":\"${AIRFLOW_PASSWORD:-admin}\"}" | jq -r .access_token)
api() { curl -fsS -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' "$@"; }

for _ in $(seq 1 60); do api "$B/api/v2/dags/$DAG" >/dev/null 2>&1 && break; sleep 5; done
api "$B/api/v2/dags/$DAG" >/dev/null || { echo "DAG $DAG not found (git-sync pending, or an import error: see 'make logs COMPONENT=airflow')"; exit 1; }
api -X PATCH "$B/api/v2/dags/$DAG" -d '{"is_paused":false}' >/dev/null
RUN=$(api -X POST "$B/api/v2/dags/$DAG/dagRuns" -d '{"logical_date":null}' | jq -r .dag_run_id)
echo "run: $RUN"
deadline=$(( $(date +%s) + TIMEOUT ))
while :; do
  STATE=$(api "$B/api/v2/dags/$DAG/dagRuns/$RUN" | jq -r .state)
  case "$STATE" in success|failed) break ;; esac
  [ "$(date +%s)" -lt "$deadline" ] || { echo "timed out (state=$STATE)"; exit 1; }
  sleep 10
done
api "$B/api/v2/dags/$DAG/dagRuns/$RUN/taskInstances" | jq -r '.task_instances[] | "  \(.task_id): \(.state)"'
echo "state: $STATE"
[ "$STATE" = success ]
