---
name: add-component
description: Add a new platform component (e.g. Kafka, Grafana, JupyterHub) to open-lakehouse via the registry. Use when asked to add, integrate or extend the platform with a new service.
---
# Add a component

1. **Pick the chart**: official/maintained chart, Apache/OSS licence, no vendor-paywalled images. Find the exact latest stable version (`helm search repo`/ArtifactHub). Do not guess versions.
2. **Scaffold**: `make new-component NAME=<name>`, then fill the TODO fields in its `components/registry.yaml` entry (repo URL under `repositories`, chart, exact `version`, namespace).
3. **Declare contracts**: `needs:` (what must be ready first), `uses: [postgres]` and/or `[storage]` if it needs a DB or object storage. Never put cloud-specific config in `components/<name>/`.
4. **Values**: write backend-neutral `components/<name>/values.yaml.gotmpl`. If `uses: [storage]`, add `backends/storage/{seaweedfs,s3,adls}/<name>.yaml.gotmpl` for EVERY storage backend (validation fails otherwise).
5. **Show chart keys, don't guess**: `helm show values <repo>/<chart> --version <v>`.
6. **Validate**: `make validate`, then `make diff PROFILE=local COMPONENT=<name>` and, if a cluster is up, `make up COMPONENT=<name>`.
7. **Smoke test + docs**: add a `@pytest.mark.component("<name>")` health check to `tests/smoke/tests/test_20_components.py` (and a flow in `test_30_flows.py` if it integrates with others); add a row to `docs/components.md`.
Leave `enabled: false` unless the user wants it on by default. Report anything you couldn't verify.
