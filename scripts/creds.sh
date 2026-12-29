#!/usr/bin/env bash
# Print the default/generated credentials for the local profile (never use these defaults outside a laptop).
set -euo pipefail
sec() { kubectl -n "$1" get secret "$2" -o "jsonpath={.data.$3}" 2>/dev/null | base64 -d; }
echo "Superset   admin / admin   (change before exposing)"
echo "Airflow    admin / admin   (change before exposing)"
echo "Airbyte    no auth (local)"
echo "Trino      any username, no password"
echo "SeaweedFS  access key: $(sec polaris lakehouse-storage access-key)  secret: $(sec polaris lakehouse-storage secret-key)"
echo "Polaris    admin client id: $(sec polaris polaris-principals admin-client-id)  secret: $(sec polaris polaris-principals admin-client-secret)"
echo "Postgres   per-component secrets <component>-db in each namespace, e.g.:"
echo "           kubectl -n airflow get secret airflow-db -o jsonpath='{.data.password}' | base64 -d"
