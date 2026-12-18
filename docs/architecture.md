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
Local object store is **SeaweedFS** (Apache-2.0) because the MinIO community repo is archived and, when tested (Dec 2026), the chart's pinned `quay.io/minio` image and other tags could not be pulled (401). Another store can be added as a backend (see `add-backend`).
Platform creates Postgres databases for every registry component that `uses: [postgres]`, even disabled ones.
Prerequisites: helm-diff must match your Helm version (v3.11.0 works with Helm 3.17); use `helmfile apply --skip-diff-on-install` on first install (the Makefile does).
Chart value keys carried over from the Azure repo (Nessie, Airbyte, Airflow metadata secret key `connection`, Trino ADLS auth) are **unverified against a live cluster**. Ingress/TLS, NetworkPolicies, per-component DB roles, Airflow DAG delivery, Superset secret key generation, and Renovate tracking of registry chart pins are open.
