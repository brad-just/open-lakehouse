#!/usr/bin/env bash
# Report missing tooling. Read-only.
set -u
miss=0
for t in kubectl helm helmfile docker python3; do
  command -v "$t" >/dev/null || { echo "MISSING required: $t"; miss=1; }
done
for t in kind terraform jq shellcheck; do
  command -v "$t" >/dev/null || echo "missing optional: $t"
done
helm plugin list 2>/dev/null | grep -q '^diff' || { echo "MISSING helm plugin: diff (helm plugin install https://github.com/databus23/helm-diff)"; miss=1; }
kubectl cluster-info >/dev/null 2>&1 && echo "cluster: reachable ($(kubectl config current-context))" || echo "cluster: not reachable"
exit $miss
