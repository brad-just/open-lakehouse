# Iceberg table maintenance

**Status: running on `local` since 2026-12-30**, all three DAGs. It covers **every Iceberg table in the catalog**: batch (`bronze` from Airbyte, `silver` and `gold` from dbt, demo, upload and benchmark tables) and streaming.

## How it runs
Scheduled Spark jobs from Airflow on the existing `spark-operator`, with the `admin` catalog level, separate from whatever writes the tables.

The job **discovers tables by listing the catalog**, never from a hand-kept list, so a new table is covered without any change. A table is skipped only if it says so itself (`lakehouse.maintenance.enabled=false`), and each run logs what it skipped.

| Piece | Where |
|---|---|
| Job (policy and table discovery) | `src/lakehouse/maintenance/spark_job.py`, copied into the Spark image at `/opt/maintenance/` |
| Submits the SparkApplication | `src/lakehouse/maintenance/launcher.py` |
| DAGs `maintenance_hourly`, `_daily` (03:00), `_weekly` | `dags/maintenance.py` |
| Permission for Airflow tasks in `lakehouse-bench` | `charts/lakehouse-core/templates/maintenance-rbac.yaml` |

New DAGs are paused by default in Airflow: unpause them to start. The first `daily` run expires snapshots older than 7 days **on every table**. Preview it first: run the job with `--mode daily --plan`, which changes nothing. Job options: `--namespace`, `--plan`, `--delete-orphans`, and `--retention-seconds` (only with `--namespace`, for tests).

Cloud profiles must push the Spark image to a registry and set `maintenance.image` in `profiles/<env>/profile.yaml`. The job uses the profile's `storage.region`.

## Policy
| | Batch tables (default) | Streaming tables (`lakehouse.maintenance.class=streaming`) |
|---|---|---|
| Compact data files (`rewrite_data_files`, `partial-progress.enabled`) | daily | hourly, including the current partition |
| Expire snapshots | daily, older than 7 days | hourly, older than 24 hours |
| Rewrite manifests | only if query planning slows | the same |
| Remove orphan files (`older_than` 3 days or more, `dry_run` first) | weekly | weekly |

Set on each table (by the job if missing):

| Property | Value |
|---|---|
| `write.metadata.delete-after-commit.enabled` | `true` |
| `write.metadata.previous-versions-max` | `20` |

- Expiry always passes `older_than` explicitly; the Spark default is 5 days.
- Compact first, then expire: compaction frees nothing until old snapshots go.
- Expiry limits time travel and rollback to the retention period. A table that needs more history overrides it with `history.expire.max-snapshot-age-ms`.
- Compaction can conflict with a batch job that replaces or merges a table. Schedule it away from pipeline runs; a failed table must not stop the others.
- dbt `table` models are rebuilt with `CREATE OR REPLACE`, so they pile up snapshots even without streaming.
- Alert when a run fails or a table's file count keeps rising.

## Verified
On `local` (Spark with Iceberg 1.12.0, Polaris 1.10.0, SeaweedFS), 2026-12-29:

- Smoke test `test_maintenance_compacts_and_expires`: a Trino table with 5 commits ended with 1 data file, 1 snapshot and the same rows; the orphan listing ran.
- A `daily --plan` run found 51 tables with no failures.
- The DAG's task code ran from an Airflow pod with the `airflow-worker` service account (`hourly`, which skips batch tables).

- `hourly` from its schedule while events arrived, 2026-12-31: 56 files of the demo stream became 1, no failures; all 9,000 events sent around it arrived exactly once, and the job kept running.
- `weekly` on 2026-12-30: success (it only lists orphans).
- First real `daily` run from the DAG, 2026-12-30: success. The row counts compared (four large tables) were unchanged. The one table inspected kept its 5 snapshots, so **scheduled expiry has not yet been seen to remove anything**.

On `local` the Spark driver does the work itself (`maintenance.executors: 0` in the profile), because an executor does not fit next to a stream. Other profiles use one executor. Each DAG task retries twice, 5 minutes apart.

Not tested: deleting orphan files, cloud storage.

## Alternative considered
Flink can compact and expire inside the ingestion job (`table.exec.iceberg.use-v2-sink`, `flink-maintenance.*`). Not chosen: Iceberg calls that sink experimental, it shares the job's resources and it covers only streamed tables. Never run both on one table.

Sources: [Iceberg maintenance](https://iceberg.apache.org/docs/latest/maintenance/), [Spark procedures](https://iceberg.apache.org/docs/latest/spark-procedures/), [Flink maintenance](https://iceberg.apache.org/docs/latest/flink-maintenance/). Schedules are starting points to tune from measurements.
