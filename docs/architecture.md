# Architecture & design decisions

```
Airbyte ──► Iceberg tables (object storage) ◄── Spark (operator, per-job pods)
                 ▲  catalog: Nessie (REST, Postgres-backed)
Superset ◄── Trino ┘            Airflow orchestrates Spark/Airbyte
```
## Decisions (ADR-style)
1. **Helmfile + registry** over Argo/Kustomize: no cluster controller needed, works on a laptop, release list is data (agent-editable, schema-validated).
2. **Contracts over conditionals**: cloud differences live in `backends/` and the `platform` chart, so components stay identical across environments.
3. **ESO for cloud, generated Secrets locally**: apps only ever read K8s Secrets. (Deviation from "ESO everywhere": a local ESO provider adds moving parts for no benefit; same Secret shape either way.)
4. **Workload identity everywhere in cloud; static credentials only for local SeaweedFS.**
5. **Spark via operator, custom image** (Iceberg/Nessie/S3A/ABFS JARs) — no Bitnami images.
6. **Nessie default, catalog pluggable** through the Iceberg REST protocol.
7. **Deterministic core, advisory skills**: `make`/scripts/schemas enforce; skills and AGENTS.md guide.

## Improvements over the original Azure-only deployment
envsubst → typed profile layers · deploy order from `needs` · contract chart instead of per-cloud Key Vault wiring · CI renders all profiles and runs an e2e smoke on kind · optional observability · benchmark framework · Renovate (chart pins stay explicit).

## Known gaps / TODO
Local object store is **SeaweedFS** (Apache-2.0): the MinIO community repo is archived and its images could not be pulled (Docker Hub `minio/minio` no longer exists, `quay.io/minio` returns 401 — checked Dec 2026).
Verified on kind (`local` profile): Superset (health, admin login, 47 metadata tables, Celery worker), Airflow 3 (API/scheduler/triggerer/dag-processor healthy, token auth, 68 metadata tables), Airbyte (bootloader migrations, server `/health`, Temporal databases, public API lists the workspace and creates a source).
**Not verified**: an Airbyte sync (so Airbyte log/state writes to SeaweedFS via `AWS_ENDPOINT_URL` are unproven), an Airflow DAG run on KubernetesExecutor (DAG delivery is a TODO), Superset querying Trino, all cloud profiles.
Chart workarounds found while deploying: Airflow chart needs `useHelmHooks: false` for its jobs under `helm --wait`; Airbyte's `minio` storage type deploys an unpullable MinIO, so `s3` + endpoint override is used; `airbyte/connector-builder-server:2.0.1` does not exist on Docker Hub, so that pod is disabled; Airbyte's Temporal needs `CREATEDB` (`postgresCreateDb` in the registry); Superset/Airflow application keys are generated in-cluster on every profile.
Platform creates Postgres databases for every registry component that `uses: [postgres]`, even disabled ones.
Prerequisites: helm-diff must match your Helm version (v3.11.0 works with Helm 3.17); use `helmfile apply --skip-diff-on-install` on first install (the Makefile does). Full stack needs roughly 8+ GB free for the cluster.
Open: Ingress/TLS, NetworkPolicies, per-component DB roles, Airflow DAG delivery, default admin passwords (Superset/Airflow `admin`), Renovate tracking of registry chart pins.
