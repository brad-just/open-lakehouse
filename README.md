# open-lakehouse

A Kubernetes-native, cloud-portable open lakehouse: **Airbyte → Apache Iceberg (Nessie catalog) → Spark / Trino → Superset**, orchestrated by Airflow.
Run it entirely in a cluster on your laptop (SeaweedFS + PostgreSQL via CloudNativePG), or point the same components at Azure (ADLS Gen2, PostgreSQL Flexible Server) or AWS (S3, RDS) by switching a profile.

> **Status: early / pre-release.** The `local` profile (SeaweedFS, CloudNativePG, Nessie, Trino, Spark operator, Superset, Airflow, Airbyte) deploys and passes the smoke test on kind, and all benchmark suites run (Trino engine; Spark engine for TPC-H). Airbyte syncs, Airflow DAG runs and Superset-to-Trino queries are **not** exercised, and the Azure/AWS profiles are untested. See [docs/architecture.md](docs/architecture.md#known-gaps--todo).

## Quick start (local)
```bash
make doctor                 # kubectl, helm, helmfile (+helm-diff), docker, kind
make cluster-up             # kind cluster
make up PROFILE=local       # deploys in dependency order
make test                   # smoke: create + query an Iceberg table via Trino
make bench SUITE=tpch SF=0.01
```
Small laptop? Disable heavy components in `profiles/local/profile.yaml`, e.g. `components: {airbyte: {enabled: false}}`.

## Concepts
`components/registry.yaml` (what) · `profiles/<env>/` (which backends, sizing) · `backends/` (per-backend config) · `charts/lakehouse-core` (contracts) — see [AGENTS.md](AGENTS.md) and [docs/](docs/).

| Profile | Storage | Postgres | Cluster |
|---|---|---|---|
| local / ci | SeaweedFS | CloudNativePG | kind |
| azure | ADLS Gen2 | Flexible Server | AKS (`terraform/modules/azure`) |
| aws | S3 | RDS | EKS (`terraform/modules/aws`) |

## AI-friendly by design
`AGENTS.md` + scoped `CLAUDE.md` files, Claude Code skills (`.claude/skills`: add-component, add-backend, deploy, run-benchmark, troubleshoot, upgrade-chart, new-profile), slash commands (`/up /down /doctor /bench`), a permissions policy and a validation hook. Everything an agent does goes through deterministic `make` targets and schema-validated data.

## Benchmarks
TPC-H, TPC-DS, ClickBench, Iceberg write throughput and concurrency scaling — [docs/benchmarks.md](docs/benchmarks.md).

## Contributing
`make validate` must pass. Add components/backends via the skills or [docs/extending.md](docs/extending.md). Licensed Apache-2.0.
