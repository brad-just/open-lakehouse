# Plan: registering Airbyte ingestions and scheduling them from Airflow

Status: **plan only, nothing below is implemented.** Facts marked (verified) were checked on the running local cluster on 2026-12-20.

## Findings that shape the plan
- (verified) The Airflow image (`apache/airflow:3.2.0`) has `apache-airflow-providers-cncf-kubernetes` but **not** the Airbyte provider.
- (verified) Airbyte 2.0.1 ships an **S3 Data Lake** destination (Iceberg) with catalog types Glue, **Nessie**, Polaris and **REST**, and a custom `s3_endpoint` field. A direct Airbyte to Iceberg path is therefore plausible. Not yet verified: that it works against Nessie plus SeaweedFS (path-style S3, static keys).
- (verified) DAGs currently ship as one ConfigMap mount per file; the Airflow chart supports git-sync (`dags.gitSync`) but it is off.
- Airbyte sync pods request about 4 GiB, so one sync at a time on a 12 GB VM.

## Target design
```
connections as code (YAML in repo)  --apply-->  Airbyte (source, destination, connection; manual schedule)
Airflow DAG (per connection or generated) --> trigger sync --> wait --> Trino/Spark transform --> Iceberg
```
Airflow owns the schedule, so every Airbyte connection is created with `schedule: manual`.

## Phases
1. **De-risk the landing path (half a day).** Create an S3 Data Lake destination by hand against Nessie (REST or native) and SeaweedFS, run the Faker sync, and query the result from Trino. Decision gate:
   - works: land raw data in Iceberg directly (`raw` namespace), transform with Trino CTAS;
   - fails: land in Postgres (works today) or S3 Parquet and load Iceberg with a Spark/Trino step.
2. **Connections as code.** `ingestion/<name>.yaml` (source, destination, streams, sync mode) plus `scripts/airbyte-apply.py`, an idempotent create-or-update over the public API (generalising `scripts/airbyte-sync-test.sh`). Secrets by reference to Kubernetes Secrets, never inline. Add `make ingest-apply` and a validate rule for the schema.
3. **Airflow can talk to Airbyte.** Build a small Airflow image (`docker/airflow`) with `apache-airflow-providers-airbyte`, wired through the registry/values like the Superset image. Create the `airbyte_default` Airflow connection from a Secret (server `airbyte-airbyte-server-svc.airbyte:8001`).
4. **DAG delivery by git-sync.** Enable `dags.gitSync` pointing at this repo (`dags/` folder, branch configurable per profile); keep the ConfigMap smoke DAG for the `ci` profile. Needs outbound network and, for private repos, a deploy-key Secret.
5. **DAG template.** `dags/ingest_<name>.py` generated from the same YAML: `AirbyteTriggerSyncOperator` (deferrable) then a transform task (`TrinoOperator`-style Trino SQL, or `SparkKubernetesOperator` for heavy jobs), then a data check. Schedule, retries, and a pool of size 1 to serialise syncs.
6. **Verify and document.** Extend the smoke suite with an `airbyte_to_iceberg` flow (trigger via Airflow, assert rows in Iceberg), add `make ingest-*` targets, README section, and an `add-ingestion` Claude skill.

## Risks and open questions
- Connector support for Nessie plus a custom S3 endpoint is the main unknown (phase 1 settles it).
- Airbyte upgrades can change connector specs: pin connector versions in the YAML.
- Memory: Airbyte sync + Trino + Airflow on 12 GB leaves little headroom; consider an optional smaller-footprint profile.
- Auth: Airbyte and Airflow run with no or default credentials locally; production needs real auth first.

## Decisions needed
1. Land raw data directly in Iceberg if phase 1 allows it, or always stage through Postgres?
2. Keep ingestion definitions in this repo, or in a separate "data pipelines" repo that git-sync reads?
3. One DAG per connection (simple) or one generated DAG per source system?
