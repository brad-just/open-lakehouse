#!/usr/bin/env bash
# Port-forward every enabled web UI/API to localhost and print the URLs. Ctrl-C stops them all.
set -euo pipefail
pids=()
cleanup() { for p in "${pids[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null; done; return 0; }
trap cleanup EXIT
fwd() { # name namespace svc local remote
  kubectl -n "$2" get svc "$3" >/dev/null 2>&1 || return 0
  kubectl -n "$2" port-forward "svc/$3" "$4:$5" >/dev/null 2>&1 &
  pids+=($!)
  printf '  %-10s http://localhost:%s\n' "$1" "$4"
}
echo "Forwarding (Ctrl-C to stop):"
fwd trino      trino         trino                       8080  8080
fwd nessie     nessie        nessie                      19120 19120
fwd superset   superset      superset                    8088  8088
fwd airflow    airflow       airflow-api-server          8081  8080
fwd airbyte    airbyte       airbyte-airbyte-server-svc  8001  8001
fwd seaweedfs  seaweedfs     seaweedfs-all-in-one        9333  9333   # master UI; filer (file browser) is :8888, S3 API :8333 has no UI
fwd grafana    observability kube-prometheus-stack-grafana 3000 80
echo "Logins: run 'make creds'"
wait
