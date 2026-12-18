#!/usr/bin/env bash
# Scaffold a new component. Does NOT guess chart/version — edit components/registry.yaml entry (marked TODO).
set -euo pipefail
NAME=${1:?usage: new-component.sh <name>}
cd "$(dirname "$0")/.."
[[ "$NAME" =~ ^[a-z0-9-]+$ ]] || { echo "name must match ^[a-z0-9-]+$"; exit 1; }
[ -e "components/$NAME" ] && { echo "components/$NAME exists"; exit 1; }
mkdir -p "components/$NAME"
cat > "components/$NAME/values.yaml.gotmpl" <<EOT
# Chart values for $NAME. Keep backend-neutral; put storage-specific values in backends/storage/<backend>/$NAME.yaml.gotmpl.
EOT
cat >> components/registry.yaml <<EOT
  $NAME:
    repo: CHANGE_ME      # TODO: key under repositories (add the repo URL if new)
    chart: CHANGE_ME     # TODO
    version: "0.0.0"     # TODO: exact pinned chart version
    namespace: $NAME
    enabled: false       # enable in a profile once smoke-tested
    # needs: []
    # uses: []           # [postgres, storage] if it consumes those contracts
    timeout: 300
EOT
echo "Scaffolded components/$NAME. Next: edit the registry entry, then 'make validate'. See docs/extending.md"
