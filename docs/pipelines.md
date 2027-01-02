# Pipelines: Airbyte → Iceberg medallion

A **pipeline** is a directory under `pipelines/` declaring one ingestion (Airbyte source, schedule), plus **dbt models** that build its silver and gold tables. Adding one is a pull request; there is no UI step and no per-pipeline code, so the number of pipelines is unlimited.

```
pipelines/<name>/pipeline.yaml        # Airbyte source, schedule, optional dbt selector (schema: schemas/pipeline.schema.json)
dbt/                                  # one dbt project for everything (dbt-trino, run by Airflow)
  dbt_project.yml                     # per-pipeline block: tags + schema silver/gold
  models/<name>/sources.yml           # the pipeline's bronze tables
  models/<name>/silver/*.sql          # -> iceberg.silver.<model>
  models/<name>/gold/*.sql            # -> iceberg.gold.<model>
  models/<name>/schema.yml            # descriptions (become Iceberg comments) and tests
```

## Data flow

| Layer | Written by | Tables | Contents |
|---|---|---|---|
| bronze | Airbyte (S3 Data Lake destination → Polaris) | `iceberg.bronze.<pipeline>_<stream>` | Raw records exactly as extracted, plus `_airbyte_*` columns. Append only; never edited by hand. |
| silver | dbt | `iceberg.silver.<model>` | Cleaned, typed, de-duplicated (typically "latest `_airbyte_extracted_at` per key"). |
| gold | dbt | `iceberg.gold.<model>` | Business-facing marts and aggregates, what Superset reads. |

Data goes **straight from the source into Iceberg** (Parquet on the object store, metadata in Polaris). Postgres is used only for service metadata, never as a staging area.

dbt runs on **Trino** (`dbt-trino`, `iceberg` catalog). Models default to `table` (rebuilt with `CREATE OR REPLACE TABLE`); change a model to `incremental` with `incremental_strategy: merge` and a `unique_key` when a table gets large. Model and column descriptions in `schema.yml` are written to Iceberg as table and column comments (`persist_docs`), so they show up in Trino and Superset. Tests (`unique`, `not_null`, `relationships`, and the repo's `min_rows`) run in the same `dbt build`, and a failing test fails the DAG. Model names are unique across the whole project (dbt enforces it).

**Streaming sources** are not pipelines in this sense: they have no Airbyte half. They are directories under `streaming/` ([how to create a Flink job](flink-jobs.md)). Flink writes their bronze and silver; their gold models live in `dbt/models/<stream>/` and run from the DAG `stream_<name>` (`dags/streams.py`) on the schedule in `stream.yaml`. A table has one writer, so a dbt model must never target a table a stream writes: `make validate` checks it.

## Two halves, both from code

1. **Airbyte side: Terraform** (`terraform/ingestion`, provider `airbytehq/airbyte`). For each `pipeline.yaml` it creates a source and a connection (manual schedule, prefix `<name>_`), plus one shared `lakehouse-bronze` destination. Run `make ingest-plan` / `make ingest-apply`; it is idempotent. Running `terraform` directly instead also needs `TF_VAR_bronze_catalog_client_secret` (the `client-secret` in Secret `airbyte/lakehouse-catalog`), which the make targets read for you. State is local and gitignored; for a team, add a remote `backend` block to `terraform/ingestion/versions.tf`.
2. **Airflow side: DAG factory** (`dags/pipelines.py`) generates `pipeline_<name>` for every `pipeline.yaml`: `airbyte_sync → dbt_build`. `dbt_build` is a `KubernetesPodOperator` that runs `dbt build --select tag:<name>` in the dbt image (`docker/dbt`, built by `make images`). A git-sync init container checks this repo out into the pod first (same repo and branch as the DAG sync), so a model change is a git push, with no image rebuild. Airflow pulls `dags/` and `pipelines/` from this repo with git-sync (profile key `dags:`; set `branch` to test a feature branch), so a merged pipeline appears in about 30 s with no redeploy. A malformed definition appears as `pipeline_<name>_INVALID` with the reason instead of breaking other DAGs.

Airflow owns the schedule (`schedule:` in `pipeline.yaml`); the Airbyte connection is manual.

## Adding a pipeline

1. `make ingest-defs FILTER=postgres` lists connector ids. Copy `pipelines/faker_demo` and edit `source` (`definition_id`, `config`; the Airbyte docs list each connector's config fields). Put credentials under `source.secrets` and supply them as `TF_VAR_source_secrets='{"NAME":"value"}'`; never commit them.
2. `make ingest-apply`, then `make run-pipeline NAME=<name>` once so the bronze tables exist (the dbt step fails until the models are written, which is fine). Look at them with `make sql`.
3. Add `dbt/models/<name>/` (sources, silver, gold, schema.yml) and a block in `dbt/dbt_project.yml` (`models.lakehouse.<name>` with `+tags: [<name>]` and the silver/gold schemas, copy faker_demo's).
4. `make validate` and `make dbt CMD=parse`, push, then `make run-pipeline NAME=<name>`. Airflow picks up the DAG and models from git on its own.

`make dbt CMD=parse` checks the project without a warehouse (CI runs the same). `make dbt CMD="build --select tag:<name>"` runs it by hand and needs `TRINO_HOST` to be reachable from the container.

## Limits of the local profile

An Airbyte sync needs about 4.4 GiB of free schedulable memory (orchestrator 2 GiB, source 1 GiB, destination 1 GiB) on top of the stack; the smoke flow skips itself below that. The S3 Data Lake destination is configured with the **POLARIS** catalog type, authenticating as the `ingest` access level (writes only inside `bronze`). Polaris cannot vend credentials for SeaweedFS (no STS), so the destination uses its own S3 keys. It needs S3-compatible storage, so the `adls` backend is not supported for direct landing yet. Cloud profiles that use AWS S3 work without a custom endpoint.
