#!/usr/bin/env bash
# Tail logs for a registry component: scripts/logs.sh <component>
set -euo pipefail
c=${1:?usage: logs.sh <component>}
cd "$(dirname "$0")/.."
ns=$(grep -A8 "^  $c:" components/registry.yaml | grep -m1 'namespace:' | awk '{print $2}')
[ -n "$ns" ] || { echo "unknown component: $c"; exit 1; }
exec kubectl -n "$ns" logs -f --tail=100 -l "app.kubernetes.io/instance=$c" --all-containers --max-log-requests=10
