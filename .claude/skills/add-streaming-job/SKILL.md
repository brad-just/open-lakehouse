---
name: add-streaming-job
description: Add or change a streaming job (a Kafka topic that Flink writes to an Iceberg bronze table). Use when asked to ingest, stream or land events from Kafka. Not for changing the streaming platform itself (Kafka, schema registry, Flink operator, new layers).
---
# Add a streaming job

Read `docs/streaming.md` first. Its rules (S1–S12) are the source of truth; this skill is the procedure.
The file format and how to run a job are in `docs/flink-jobs.md`; `streaming/purchases_demo` is the example to copy.
`charts/stream-jobs` runs the streams listed in the profile's `streaming.jobs`; on kind, `make stream-up NAME=<name>` adds one.

## 1. Check that the platform can run it
The target profile must set `streaming.backend`. If it does not, **its cluster cannot run a stream**: say so and stop.
Never hand-write a `FlinkDeployment` as a shortcut.

## 2. Check the target table
Jobs write bronze only for now (`docs/flink-jobs.md`). If the request needs another layer, say that it is platform work
that is not built yet and stop. Check that no dbt model, pipeline or other stream writes the target table (S1).

## 3. Add the job
1. Copy the demo directory under `streaming/`; the directory name is the stream name.
2. In `stream.yaml`, declare topic, schema, sink table and checkpoint interval. No credentials.
3. Write SQL only for what the layer allows. Give every stateful operation a state TTL.
4. `make validate`, then preview with `make diff PROFILE=local`. Deploying needs the user's approval.

## 4. Verify, with evidence
Produce test events including one bad record. Show: rows in Trino within the freshness target, the bad record in the
dead-letter topic, and after deleting a TaskManager pod no missing or duplicate offsets
(`_kafka_partition`, `_kafka_offset`). On the 12 GB VM scale idle components down first and restore them afterwards.

## 5. Report
State what was verified and what was not. Update `docs/streaming.md` when a version, rule or measurement changes.
