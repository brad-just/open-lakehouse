# open-lakehouse

A Kubernetes-native, cloud-portable open lakehouse for batch and streaming data, in Apache Iceberg tables (Polaris catalog):
- **Batch**: **Airbyte → Iceberg → dbt on Trino**, orchestrated by Airflow.
- **Streaming**: **Kafka → Flink → Iceberg**, queryable within seconds. A profile turns it on; today only `local` does.
- **Shared**: Trino and Superset for queries, Spark for jobs and table maintenance.

Run it entirely in a cluster on your laptop (SeaweedFS + PostgreSQL via CloudNativePG), or point the same components at Azure (ADLS Gen2, PostgreSQL Flexible Server) or AWS (S3, RDS) by switching a profile.

> **Status: early / pre-release.** The `local` profile (SeaweedFS, CloudNativePG, Polaris, Trino, Spark operator, Airbyte, Airflow, Superset, Kafka, schema registry, Flink operator) is deployed and verified end to end on kind: Airbyte sync, a demo stream from Kafka to Iceberg bronze and silver, Airflow DAG run on the KubernetesExecutor, Superset querying Trino, and all benchmark suites. The Azure and AWS profiles render and validate but have **not** been applied to a real cloud account. See [docs/architecture.md](docs/architecture.md#known-gaps--todo).

## Prerequisites
| Tool | Why | Notes |
|---|---|---|
| Docker runtime | kind nodes, image builds | Docker Desktop, or Colima: `colima start --cpu 4 --memory 12 --disk 40` |
| `kind`, `kubectl`, `helm` 3.x, `helmfile` ≥ 1.1, `helm-diff` 3.11 | deploy | Helm **4** is not supported yet (`helm plugin install` changed) |
| `uv` | smoke suite | `brew install uv` (it provisions its own Python ≥ 3.11) |
| 12 GB RAM for the VM | full `local` stack with Spark jobs and Airbyte syncs | 10 GB runs the stack but thrashes under those jobs. Use the `ci` profile (~4 GB) on small machines |

`make doctor` checks all of the above.

## Quick start (local)
```bash
make doctor
make quickstart            # kind cluster + build/load images + deploy everything + smoke suite
```
or step by step:
```bash
make cluster-up KIND_CONFIG=kind/kind-ci.yaml   # single-node kind cluster
make images load-images                         # Superset, Spark, bench, dbt, Flink, Airbyte stub images
make up PROFILE=local                           # deploys in dependency order (~15-25 min first time)
make smoke                                      # verifies every enabled component and the flows between them
```
Smaller footprint: `make up PROFILE=ci` deploys only SeaweedFS, CloudNativePG, Polaris, Trino and the Spark operator.

## Using the platform
```bash
make ui         # port-forwards: Trino :8080, Polaris :8181, Superset :8088, Airflow :8081, Airbyte :8001, S3 :8333
make creds      # default logins (Superset/Airflow: admin/admin on the local profile only)
make sql                            # interactive Trino shell on the Iceberg catalog
make sql Q="select * from tpch.tiny.nation limit 5"
make logs COMPONENT=polaris
make status                         # releases + any unhealthy pods
```
- **Demo data**: `make demo-data` loads the TPC-H tables into `iceberg.demo` (plus a `revenue_by_nation` view); `make demo-data SCALE=sf1` for ~9M rows. Then query it from `make sql`, Superset (database `trino-lakehouse`, schema `demo`) or any Trino client.
- **Load your own file**: `make load-file FILE=path/to/data.csv` creates `iceberg.uploads.data`. Formats: CSV, TSV, Parquet, JSON lines (`.jsonl`/`.ndjson`), chosen by extension. Options: `TABLE=schema.name` to pick the destination, `MODE=append` to add rows, `MODE=replace` to drop and recreate (the default `create` refuses to overwrite an existing table). The schema is inferred by Arrow and column names are lower-cased with symbols replaced by `_`. The file is written through the Polaris REST catalog into the object store, so Trino, Spark and Superset see it at once. It runs with `uv` (no install step) and needs the in-cluster SeaweedFS backend; on cloud profiles load via Trino, Spark or Airbyte.
- **Query Iceberg**: `make sql`, then `create schema iceberg.demo; create table iceberg.demo.t as select * from tpch.tiny.orders;`. Data files land in the object store (`lakehouse` bucket), catalog state in Polaris, Polaris state in Postgres.
- **Superset**: register a database with URI `trino://admin@trino.trino.svc.cluster.local:8080/iceberg`.
- **Pipelines (medallion)**: `pipelines/<name>/` holds an Airbyte source definition; `dbt/` holds the silver/gold models. `make ingest-apply` registers them in Airbyte with Terraform; Airflow (git-sync from this repo) generates one `pipeline_<name>` DAG each: Airbyte lands raw data **directly in Iceberg** (`bronze`), dbt (on Trino) builds `silver` and `gold`. Try `make ingest-apply && make run-pipeline NAME=faker_demo`. See [docs/pipelines.md](docs/pipelines.md); auth is optional and easy to add later: [docs/authentication.md](docs/authentication.md).
- **Airflow**: DAGs come from `dags/` in this repo via git-sync (`dags:` in the profile selects repo/branch). Postgres holds metadata only, never data.
- **Airbyte**: logs/state use the in-cluster object store; sync data goes straight to Iceberg through Polaris.
- **Spark**: submit a `SparkApplication` in a namespace listed under `spark.jobNamespaces` (`default`, `lakehouse-bench`); the Iceberg/Polaris catalog settings are in `backends/storage/<backend>/spark-conf.properties`.

## Stream processing
Set `streaming.backend: strimzi` in a profile to add Kafka, a schema registry and the Flink operator (on in `local`, off elsewhere). Design, rules and roadmap: [docs/streaming.md](docs/streaming.md). One Flink job per directory in `streaming/` reads a topic once and writes `bronze` (as delivered) and, optionally, `silver` (cleaned, de-duplicated); dbt builds `gold` on top on a schedule. Demo job and how to write your own: [docs/flink-jobs.md](docs/flink-jobs.md).

`make events ARGS='--count 5 --rate 0'` prints synthetic purchase events for testing (add `--bootstrap-servers` for Kafka). Airflow DAGs compact and expire every Iceberg table ([docs/maintenance.md](docs/maintenance.md)).

## Smoke tests
`make smoke` runs a [uv](https://docs.astral.sh/uv/)-managed pytest suite (`tests/smoke/`) that only tests components enabled in the profile:
cluster and pod health → Postgres/storage contracts per consumer → per-component health (Polaris, Trino, Spark operator, Airflow, Superset, Airbyte) → flows (Trino Iceberg round trip, Spark writes / Trino reads, Airflow DAG run, Superset→Trino query, Airbyte sync).
`make smoke SMOKE_ARGS=--fast` skips the slow flows (Spark job, Airflow DAG, Airbyte sync); the Airbyte flow skips itself when the node lacks ~4.4 GiB of schedulable memory; `SMOKE_ARGS='-k trino'` selects tests. A JUnit report is written to `tests/smoke/smoke-report.xml`.

## Benchmarks
```bash
make bench SUITE=tpch ENGINE=trino SF=0.01       # suites: tpch tpcds clickbench iceberg-write concurrency
make bench SUITE=tpch ENGINE=spark SF=0.01       # Spark engine reads tables loaded by the Trino run first
make bench-report
```
Results are schema-validated JSON in `bench/results/`. Details and caveats: [docs/benchmarks.md](docs/benchmarks.md).

## Concepts
`components/registry.yaml` (what) · `profiles/<env>/` (which backends, sizing) · `backends/` (per-backend config) · `charts/lakehouse-core` (contracts) — see [AGENTS.md](AGENTS.md) and [docs/](docs/).

| Profile | Storage | Postgres | Cluster |
|---|---|---|---|
| local / ci | SeaweedFS | CloudNativePG | kind |
| azure | ADLS Gen2 | Flexible Server | AKS (`terraform/modules/azure`) |
| aws | S3 | RDS | EKS (`terraform/modules/aws`) |

## Make targets
Run `make help` for the full list: `doctor validate cluster-up cluster-down up diff down status smoke bench bench-report images load-images ui creds sql logs demo-data load-file ingest-plan ingest-apply ingest-defs run-pipeline dbt fmt fmt-check quickstart new-component`.

## Troubleshooting
- **Pods Pending / `Insufficient memory`, API server timeouts**: the full stack plus a Spark job or Airbyte sync needs a 12 GB VM. On smaller VMs scale Trino and Superset to 0 for those jobs, or use the `ci` profile.
- **Stopped and restarted the VM**: start Colima, then `docker start lakehouse-control-plane`; pods recover on their own after a few minutes (Postgres and Polaris first).
- **`helm plugin install` fails**: you have Helm 4; install 3.17.
- **Images not found in kind**: `make images load-images`.
- More: `.claude/skills/troubleshoot` and [docs/next-steps.md](docs/next-steps.md).

## AI-friendly by design
`AGENTS.md` + scoped `CLAUDE.md` files, Claude Code skills (`.claude/skills`: add-component, add-backend, deploy, run-benchmark, troubleshoot, upgrade-chart, new-profile, add-pipeline, add-streaming-job), slash commands (`/up /down /doctor /bench`), a permissions policy and a validation hook. Everything an agent does goes through deterministic `make` targets and schema-validated data.

## Contributing
Run `make hooks` once after cloning: it installs git pre-commit and pre-push hooks (Black, ruff, `mypy --strict`, JSON formatting, schema drift, repo checks, gitleaks, unit tests on push) that mirror CI. `make precommit` runs them all on demand. The hooks need a reasonably recent `git`; `pre-commit` is pinned to a release that works with git 2.13 and later. `make validate` must pass. Python follows the guidelines in [AGENTS.md](AGENTS.md). Add components/backends via the skills or [docs/extending.md](docs/extending.md). Licensed Apache-2.0.
