# Architecture & design decisions

```
Airbyte ──► Iceberg tables (object storage) ◄── Spark (operator, per-job pods)
                 ▲  catalog: Polaris (REST, Postgres-backed, RBAC)
Superset ◄── Trino ┘            Airflow orchestrates Spark/Airbyte
```
Optional, on in `local` (see [streaming.md](streaming.md)): producers ──► Kafka ──► Flink ──► Iceberg `bronze`, later `silver`; `gold` stays in dbt.

## Decisions (ADR-style)
1. **Helmfile + registry** over Argo/Kustomize: no cluster controller needed, works on a laptop, release list is data (agent-editable, schema-validated).
2. **Contracts over conditionals**: cloud differences live in `backends/` and the `platform` chart, so components stay identical across environments.
3. **ESO for cloud, generated Secrets locally**: apps only ever read K8s Secrets. (Deviation from "ESO everywhere": a local ESO provider adds moving parts for no benefit; same Secret shape either way.)
4. **Workload identity everywhere in cloud; static credentials only for local SeaweedFS.**
5. **Spark via operator, custom image** (Iceberg/S3A/ABFS JARs) — no Bitnami images.
6. **Apache Polaris is the catalog** (Iceberg REST, OAuth2, role-based access control), pluggable through the Iceberg REST protocol. It replaced Nessie because Polaris is more actively maintained and offers fine-grained access control; Nessie's branching is not needed. Catalog data was recreated, not migrated.
7. **Deterministic core, advisory skills**: `make`/scripts/schemas enforce; skills and AGENTS.md guide.
8. **Streaming is Kafka (KRaft, Strimzi) plus Flink (Kubernetes operator)** — _accepted; platform built, job chart is phase 2_. The target is seconds (tables queryable within about 30 s); Flink fits that better than Spark micro-batches and gives event-time, state and a CDC path. Jobs are PyFlink with Flink SQL. Gated on the phase 0 spike.
9. **Stream through silver, built bronze-first** — _accepted; bronze works, silver is phase 3_. Flink owns `bronze` and row-level `silver` for streaming sources; dbt owns the rest and `gold`. One writer per table. No Kappa replay architecture.
10. **Table maintenance ships with the first streaming job** — _built_. Compaction and snapshot expiry run as scheduled Spark jobs, separate from ingestion.

## Improvements over the original Azure-only deployment
envsubst → typed profile layers · deploy order from `needs` · contract chart instead of per-cloud Key Vault wiring · CI renders all profiles and runs an e2e smoke on kind · optional observability · benchmark framework · Renovate (chart pins stay explicit).

## Known gaps / TODO
Local object store is **SeaweedFS** (Apache-2.0): the MinIO community repo is archived and its images could not be pulled (Docker Hub `minio/minio` no longer exists, `quay.io/minio` returns 401 — checked Dec 2026).
Verified on kind (`local` profile, 12 GB VM) by `make smoke` (24 checks): all pods healthy; Postgres and storage contracts for every consumer; S3 round trip; Nessie Iceberg REST; Trino catalogs and an Iceberg CTAS/INSERT/SELECT round trip; a Spark job (spark-operator) writing an Iceberg table that Trino reads back; Airflow 3 health plus a `lakehouse_smoke` DAG run on the KubernetesExecutor; Superset registering Trino and running a SQL Lab query; an Airbyte Faker to Postgres sync with logs/state in SeaweedFS.
**Not verified**: all cloud profiles (Azure/AWS); Airflow git-sync DAG delivery (DAGs ship via a ConfigMap); observability stack; scale factors above 1. Observation: Nessie's Iceberg REST service reported one snapshot after CTAS + INSERT.
Chart workarounds found while deploying: Airflow chart needs `useHelmHooks: false` for its jobs under `helm --wait`; Airbyte's `s3` storage type ignores `AWS_ENDPOINT_URL` (it called real AWS), so the `minio` type is used with `global.storage.minio.endpoint` pointing at SeaweedFS, and a no-op stub image (`docker/airbyte-minio-stub`) replaces the MinIO pod the chart always deploys; `airbyte/connector-builder-server:2.0.1` does not exist on Docker Hub, so that pod is disabled; Airbyte's Temporal needs `CREATEDB` (`postgresCreateDb` in the registry); Superset/Airflow application keys are generated in-cluster on every profile. Airbyte sync pods request ~4 GiB (orchestrator 2Gi, source 1Gi, destination 1Gi) regardless of `JOB_MAIN_CONTAINER_*` settings.
Platform creates Postgres databases for every registry component that `uses: [postgres]`, even disabled ones.
Prerequisites: helm-diff must match your Helm version (v3.11.0 works with Helm 3.17); use `helmfile apply --skip-diff-on-install` on first install (the Makefile does). The full `local` stack plus Spark jobs and Airbyte syncs needs a 12 GB VM (`colima start --cpu 4 --memory 12`); at 10 GB the node thrashes when a Spark job and a sync run alongside Trino/Airflow/Superset.
Open: Ingress/TLS, NetworkPolicies, per-component DB roles, Airflow git-sync DAG delivery, default admin passwords (Superset/Airflow `admin`), Renovate tracking of registry chart pins.
