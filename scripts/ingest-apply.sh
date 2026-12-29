#!/usr/bin/env bash
# Register every pipelines/<name>/pipeline.yaml in Airbyte with Terraform (terraform/ingestion).
#   scripts/ingest-apply.sh [plan|apply|destroy]   (default: apply)
# Port-forwards Airbyte, derives the bronze destination from the active profile, and passes secrets through TF_VAR_*
# environment variables so nothing sensitive is written to disk. Terraform state is local (terraform/ingestion/*.tfstate,
# gitignored): for a shared/cloud setup configure a remote backend (see docs/pipelines.md).
set -euo pipefail
ACTION=${1:-apply}
PROFILE=${PROFILE:-local}
cd "$(dirname "$0")/.."
TF=terraform/ingestion

backend=$(scripts/profile-get.py "$PROFILE" storage.backend)
bucket=$(scripts/profile-get.py "$PROFILE" storage.bucket 2>/dev/null || echo lakehouse)
[ "$backend" != adls ] || { echo "The Airbyte S3 Data Lake destination needs S3-compatible storage; the adls backend is not supported for direct bronze landing yet."; exit 1; }

PORT=${AIRBYTE_LOCAL_PORT:-18001}
kubectl -n airbyte port-forward svc/airbyte-airbyte-server-svc "$PORT:8001" >/dev/null 2>&1 &
PF=$!; trap 'kill $PF 2>/dev/null || true' EXIT
for _ in $(seq 1 30); do curl -fs "http://localhost:$PORT/api/v1/health" >/dev/null 2>&1 && break; sleep 1; done
curl -fs "http://localhost:$PORT/api/v1/health" >/dev/null || { echo "Airbyte is not reachable (is the airbyte component running?)"; exit 1; }

WORKSPACE=$(curl -fs "http://localhost:$PORT/api/public/v1/workspaces" | sed -E 's/.*"workspaceId":"([^"]+)".*/\1/')

if [ "$backend" = seaweedfs ]; then
  endpoint=$(kubectl -n airbyte get secret lakehouse-storage -o jsonpath='{.data.endpoint}' | base64 -d)
  access=$(kubectl -n airbyte get secret lakehouse-storage -o jsonpath='{.data.access-key}' | base64 -d)
  TF_VAR_bronze_secret_access_key=$(kubectl -n airbyte get secret lakehouse-storage -o jsonpath='{.data.secret-key}' | base64 -d)
  export TF_VAR_bronze_secret_access_key
  s3_endpoint="\"s3_endpoint\": \"$endpoint\","
  keys="\"access_key_id\": \"$access\","
else
  s3_endpoint=""; keys=""   # real S3: endpoint default, workload identity instead of static keys
fi

# Airbyte writes bronze as the `ingest` access level of the Polaris catalog (Secret lakehouse-catalog in its namespace).
TF_VAR_bronze_catalog_client_secret=$(kubectl -n airbyte get secret lakehouse-catalog -o jsonpath='{.data.client-secret}' | base64 -d)
export TF_VAR_bronze_catalog_client_secret

cat > "$TF/local.auto.tfvars.json" <<JSON
{
  "airbyte_server_url": "http://localhost:$PORT/api/public/v1",
  "workspace_id": "$WORKSPACE",
  "bronze": {
    $s3_endpoint
    $keys
    "bucket": "$bucket",
    "warehouse_location": "s3://$bucket/warehouse/",
    "catalog_uri": "http://polaris.polaris.svc.cluster.local:8181/api/catalog"
  }
}
JSON
trap 'rm -f "$TF/local.auto.tfvars.json"; kill $PF 2>/dev/null || true' EXIT

terraform -chdir="$TF" init -input=false -upgrade=false >/dev/null
case "$ACTION" in
  plan)    terraform -chdir="$TF" plan -input=false ;;
  apply)   terraform -chdir="$TF" apply -input=false -auto-approve ;;
  destroy) terraform -chdir="$TF" destroy -input=false -auto-approve ;;
  *) echo "usage: ingest-apply.sh [plan|apply|destroy]"; exit 1 ;;
esac
