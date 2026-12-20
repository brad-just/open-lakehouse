---
name: add-pipeline
description: Add a new data ingestion pipeline (Airbyte source landing in Iceberg bronze, plus silver/gold Trino SQL and an Airflow DAG) to open-lakehouse. Use when asked to ingest, load or register a new source or dataset.
---
# Add a pipeline

Read `docs/pipelines.md` first. A pipeline is a directory; no Terraform or DAG code changes.

1. Find the connector id: `make ingest-defs FILTER=<name>` (needs Airbyte running). Do not guess ids or config fields; check the connector's Airbyte docs.
2. `cp -r pipelines/faker_demo pipelines/<name>` and edit `pipeline.yaml`: `name` must equal the directory (lowercase, digits, `_`), `source.definition_id`, `source.config`. Credentials go under `source.secrets` (value supplied as `TF_VAR_source_secrets`), never inline.
3. Run `make ingest-apply` and `make run-pipeline NAME=<name>` once so bronze exists, then inspect it with `make sql` (`show tables from iceberg.bronze`, `describe ...`) before writing silver/gold SQL against real column names.
4. Silver: one `SELECT` per file, de-duplicate on the key by latest `_airbyte_extracted_at`, cast types, drop `_airbyte_*` columns. Gold: aggregates for consumers. File name = table name (`01_` prefixes order dependencies).
5. Add `checks` (row counts) to `pipeline.yaml`, run `make validate`, re-run the pipeline, and report the row counts.

Never stage data in Postgres. Table names must be unique across pipelines.
