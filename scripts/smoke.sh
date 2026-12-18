#!/usr/bin/env bash
# Smoke tests: for each enabled component, assert its workloads are Ready, then run end-to-end checks.
set -euo pipefail
PROFILE=${1:-local}
cd "$(dirname "$0")/.."
kubectl wait --for=condition=Ready pod --all -A --field-selector=status.phase=Running --timeout=300s >/dev/null
echo "pods ready"
# End-to-end: create + query an Iceberg table through Trino (exercises Nessie, Postgres, object storage).
kubectl -n trino exec deploy/trino-coordinator -- trino --execute \
  "CREATE SCHEMA IF NOT EXISTS iceberg.smoke; CREATE TABLE IF NOT EXISTS iceberg.smoke.t AS SELECT 1 AS x; SELECT count(*) FROM iceberg.smoke.t; DROP TABLE iceberg.smoke.t"
echo "smoke: ok ($PROFILE)"
