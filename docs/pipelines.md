# Pipelines: Airbyte → Iceberg medallion

A **pipeline** is a directory under `pipelines/` that declares everything about one ingestion. Adding one is a pull request; there is no UI step and no per-pipeline code, so the number of pipelines is unlimited.

```
pipelines/<name>/
  pipeline.yaml        # Airbyte source, schedule, checks   (schema: schemas/pipeline.schema.json)
  silver/*.sql         # one SELECT per file -> iceberg.silver.<file name>
  gold/*.sql           # one SELECT per file -> iceberg.gold.<file name>
```

## Data flow

| Layer | Written by | Tables | Contents |
|---|---|---|---|
| bronze | Airbyte (S3 Data Lake destination → Nessie) | `iceberg.bronze.<pipeline>_<stream>` | Raw records exactly as extracted, plus `_airbyte_*` columns. Append only; never edited by hand. |
| silver | Trino, from `silver/*.sql` | `iceberg.silver.<table>` | Cleaned, typed, de-duplicated (typically "latest `_airbyte_extracted_at` per key"). |
| gold | Trino, from `gold/*.sql` | `iceberg.gold.<table>` | Business-facing marts and aggregates, what Superset reads. |

Data goes **straight from the source into Iceberg** (Parquet on the object store, metadata in Nessie). Postgres is used only for service metadata (Airbyte, Airflow, Nessie, Superset state), never as a staging area.

Silver and gold are rebuilt each run with `CREATE OR REPLACE TABLE ... AS <select>`. Files run in name order, silver before gold; prefix with `01_`, `02_` when one table reads another in the same layer (the prefix is stripped from the table name). Each table name must be unique across pipelines (`make validate` checks).

## Two halves, both from code

1. **Airbyte side: Terraform** (`terraform/ingestion`, provider `airbytehq/airbyte`). For each `pipeline.yaml` it creates a source and a connection (manual schedule, prefix `<name>_`), plus one shared `lakehouse-bronze` destination. Run `make ingest-plan` / `make ingest-apply`; it is idempotent. State is local and gitignored; for a team, add a remote `backend` block to `terraform/ingestion/versions.tf`.
2. **Airflow side: DAG factory** (`dags/pipelines.py`) generates `pipeline_<name>` for every `pipeline.yaml`: `ensure_schemas → airbyte_sync → silver_* → gold_* → checks`. Airflow pulls `dags/` and `pipelines/` from this repo with git-sync (profile key `dags:`; set `branch` to test a feature branch), so a merged pipeline appears in about 30 s with no redeploy. A malformed definition appears as `pipeline_<name>_INVALID` with the reason instead of breaking other DAGs.

Airflow owns the schedule (`schedule:` in `pipeline.yaml`); the Airbyte connection is manual.

## Adding a pipeline

1. `make ingest-defs FILTER=postgres` lists connector ids. Copy `pipelines/faker_demo` and edit `source` (`definition_id`, `config`; the Airbyte docs list each connector's config fields). Put credentials under `source.secrets` and supply them as `TF_VAR_source_secrets='{"NAME":"value"}'`; never commit them.
2. Write the silver/gold SQL. Check bronze table and column names after the first sync: `make sql`, `show tables from iceberg.bronze`.
3. `make validate`, then `make ingest-apply` (creates the Airbyte objects) and `make run-pipeline NAME=<name>`.
4. Merge. Airflow picks up the DAG on its own.

## Limits of the local profile

An Airbyte sync needs about 4.4 GiB of free schedulable memory (orchestrator 2 GiB, source 1 GiB, destination 1 GiB) on top of the stack; the smoke flow skips itself below that. The S3 Data Lake destination is configured with Nessie's **native** catalog on purpose: via Nessie's Iceberg REST endpoint the connector fails against a custom S3 endpoint (`URI not allowed for signing`). It needs S3-compatible storage, so the `adls` backend is not supported for direct landing yet. Cloud profiles that use AWS S3 work without a custom endpoint.
