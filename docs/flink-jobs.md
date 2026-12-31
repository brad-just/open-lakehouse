# How to create a Flink job

A stream is a directory under `streaming/`, the way a batch pipeline is a directory under `pipelines/`. You write no Python and no DDL: the shared runner (`src/lakehouse/streaming/job.py`) does the rest. Design and rules: [streaming.md](streaming.md).

> **Status:** jobs run on the `local` profile, on the platform's Kafka, schema registry and Flink operator. `make stream-up` starts them until the job chart ([phase 2](streaming.md#roadmap)).

## Batch and streaming side by side

| | Batch ([pipelines.md](pipelines.md)) | Streaming |
|---|---|---|
| Definition | `pipelines/<name>/pipeline.yaml` | `streaming/<name>/stream.yaml` |
| Input contract | the Airbyte connector | `schema.avsc` (Avro) |
| Transform | `dbt/models/<name>/**/*.sql` | `bronze.sql`, one `SELECT` |
| Runs | on a schedule | continuously |
| Demo | `faker_demo` | `purchases_demo` |
| Layers written | bronze, silver, gold | bronze only for now |

## Run the demo

Needs the local platform with `streaming.backend: strimzi` (the `local` default). The 12 GB VM cannot hold a job next to Airbyte, Airflow and Superset: scale them to 0 first (see `CLAUDE.local.md`) and restore them afterwards.

```bash
make stream-up NAME=purchases_demo
```

```bash
make stream-send NAME=purchases_demo ARGS='--count 3000 --rate 100 --malformed-rate 0.01 --duplicate-rate 0.01'
```

```bash
make sql Q="select count(*), count(distinct event_id), max(event_time) from iceberg.bronze.purchases_demo"
```

Rows appear once per checkpoint (10 s). Duplicates that the producer sends are kept: bronze records what was delivered. Malformed records go to `events.purchases.dlq`.

```bash
cd tests/smoke && uv run pytest tests/test_40_streaming.py
```

The job checks skip when no stream is deployed.

```bash
make stream-down NAME=purchases_demo
```

`stream-down` removes the job. Its topics, Iceberg table, checkpoints and registered schema stay.

## Add your own stream

1. `cp -r streaming/purchases_demo streaming/<name>`. The name is lowercase letters, digits and `_`.
2. Edit `stream.yaml`:

   | Key | Meaning |
   |---|---|
   | `name` | Must equal the directory |
   | `source.topic` | Kafka topic. Bad records go to `<topic>.dlq` |
   | `source.schema` | Avro file in the same directory |
   | `sink.table` | `bronze.<table>`. One writer per table; names starting with a pipeline's name belong to Airbyte |
   | `checkpoint_seconds` | 5–30. How often new rows become visible; shorter means more small files |

3. Edit `schema.avsc`. Supported field types: `string`, `long`, `int`, `double`, `boolean`, `timestamp-millis`, and `["null", <type>]`. Anything else fails `make validate`.
4. Edit `bronze.sql`: a single `SELECT ... FROM events`, without `INSERT` or a trailing statement. `events` has every schema field plus `_kafka_partition` and `_kafka_offset`. A `timestamp-millis` field arrives as epoch milliseconds: convert it with `TO_TIMESTAMP_LTZ(col, 3)`. Quote reserved words with backticks (`` `sequence` ``).
5. `make validate`, then `make stream-up NAME=<name>`.

The sink table is created from the columns `bronze.sql` selects, marked `lakehouse.maintenance.class=streaming` so [maintenance](maintenance.md) compacts it hourly.

`make stream-send` produces synthetic **purchases**, so it fits only a schema with those fields. For another schema, publish from your own producer in the Confluent wire format (a zero byte, the 4-byte schema id, the Avro body) with the settings in Secret `lakehouse-streaming`, and the schema registered as `<topic>-value`.

## Rules for the SQL

- Keep bronze as delivered: add columns, convert types, but do not filter or de-duplicate.
- Stateless only. Joins, aggregations and windows need state, TTLs and upgrade testing that the runner does not provide yet.
- **Changing columns is not handled.** The table is created once (`CREATE TABLE IF NOT EXISTS`), so a changed `SELECT` fails against the old table. Locally, drop the table. Adding columns in place is phase 2 work.
- `make stream-up` recreates the job without its Flink state. It continues from the offsets committed at the last checkpoint, so stopping it between a commit to Iceberg and one to Kafka can repeat a few rows. Upgrades that keep state are phase 2.

## When it does not work

| Symptom | Look at |
|---|---|
| Job stays `CREATED` | `kubectl -n lakehouse-bench get pods`: a `Pending` TaskManager means not enough CPU or memory. Startup takes 2–3 minutes |
| Job restarts | `kubectl -n lakehouse-bench logs deploy/<name-with-dashes>` |
| No rows | Records in the `.dlq` topic mean they were not framed Avro, or their schema id is unknown |
| `make validate` fails on `streams` | The message names the file and the problem |

The deployment turns off PyFlink's environment logging, which would otherwise print the catalog and Kafka credentials. Keep that setting in the job chart.
