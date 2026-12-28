---
name: upgrade-chart
description: Upgrade a component's pinned Helm chart or image version safely. Use for version bumps and Renovate PR review.
---
# Upgrade a chart

1. Read the chart's release notes/changelog for the old→new range; list breaking value changes.
2. `helm show values <repo>/<chart> --version <new>` and diff against the keys used in `components/<name>/values.yaml.gotmpl` and `backends/*/*/<name>.yaml.gotmpl`; fix renamed/removed keys.
3. Bump `version` in `components/registry.yaml` only (exact version).
4. `make validate && make diff PROFILE=local COMPONENT=<name>`; on a local cluster `make up COMPONENT=<name> && make test`.
5. Version coupling: Spark image (`docker/spark` ARGs) ↔ Polaris server ↔ Iceberg runtime. Check `docs/components.md` compatibility table.
