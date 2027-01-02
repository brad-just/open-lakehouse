---
name: add-streaming-job
description: Add or change a streaming job (a Kafka topic that Flink writes to Iceberg bronze and, optionally, silver, with dbt gold on top). Use when asked to ingest, stream or land events from Kafka. Not for changing the streaming platform itself (Kafka, schema registry, Flink operator, the shared runner).
---
# Add a streaming job

Read `docs/streaming.md` first. Its rules (S1–S12) are the source of truth; this skill is the procedure.
The file format and how to run a job are in `docs/flink-jobs.md`; `streaming/purchases_demo` is the example to copy.
`charts/stream-jobs` runs the streams listed in the profile's `streaming.jobs`; on kind, `make stream-up NAME=<name>` adds one.

## 1. Check that the platform can run it
The target profile must set `streaming.backend`. If it does not, **its cluster cannot run a stream**: say so and stop.
Never hand-write a `FlinkDeployment` as a shortcut.

## 2. Choose the layers
- **Bronze** always: every record as delivered.
- **Silver** when readers need clean rows within seconds: row-level work and de-duplication on a key. Agree the
  de-duplication window with the user: it costs state, and later repeats get through.
- **Gold** is dbt on a schedule. Joins, aggregates and history go there, never in `silver.sql`. If gold itself must be
  seconds fresh, that is pattern C in `docs/streaming.md`: it is not built, so say so and stop.

`make validate` refuses a table that a dbt model, pipeline or other stream already writes (S1).

## 3. Add the job
1. Copy the demo directory under `streaming/`; the directory name is the stream name.
2. In `stream.yaml`, declare topic, schema, tables, checkpoint interval and, if wanted, `silver.deduplicate` and `dbt`.
   No credentials. Delete `silver.sql` and the `silver` block for a bronze-only stream.
3. Write `bronze.sql` and `silver.sql`. Declare de-duplication in `stream.yaml`, never in SQL: the runner gives it its
   TTL and a fixed operator ID (S6).
4. Gold: models in `dbt/models/<name>/gold`, a source for the silver table, tests, and a block in `dbt/dbt_project.yml`.
   Do not assume a silver key is unique forever: de-duplicate again.
5. Changing a stream that already runs? Read "Change a stream" in `docs/flink-jobs.md` first.
6. `make validate`, then preview with `make diff PROFILE=local`. Deploying needs the user's approval.

## 4. Verify, with evidence
Produce test events including one bad record. Show: rows in Trino within the freshness target, the bad record in the
dead-letter topic, and after deleting a TaskManager pod no missing or duplicate offsets
(`_kafka_partition`, `_kafka_offset`). With silver, also publish the same `--run-id` twice: bronze has both deliveries,
silver one row per event. `tests/smoke/tests/test_40_streaming.py` does all of this (`SMOKE_STREAM=<name>`). On the 12 GB VM scale idle components down first and restore them afterwards.

## 5. Report
State what was verified and what was not. Update `docs/streaming.md` when a version, rule or measurement changes.
