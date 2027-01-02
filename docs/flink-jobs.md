# How to create a Flink job

A stream is a directory under `streaming/`, the way a batch pipeline is a directory under `pipelines/`. You write no Python and no DDL: the shared runner (`src/lakehouse/streaming/job.py`) does the rest. Design and rules: [streaming.md](streaming.md).

> **Status:** proven on the `local` profile only. Cloud profiles need an image their cluster can pull and are untested ([phase 4](streaming.md#roadmap)).

## Batch and streaming side by side

| | Batch ([pipelines.md](pipelines.md)) | Streaming |
|---|---|---|
| Definition | `pipelines/<name>/pipeline.yaml` | `streaming/<name>/stream.yaml` |
| Input contract | the Airbyte connector | `schema.avsc` (Avro) |
| Transform | `dbt/models/<name>/**/*.sql` | `bronze.sql`, one `SELECT` |
| Runs | on a schedule | continuously, when listed in the profile's `streaming.jobs` |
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

The job checks skip when no stream is deployed. The slow ones measure freshness and kill the TaskManager and the JobManager while events arrive.

```bash
make stream-down NAME=purchases_demo
```

`stream-down` removes the job. Its topics, Iceberg table, checkpoints and registered schema stay. Started again, it continues from its last committed Kafka offsets, not from its Flink state.

## How a job is deployed

`charts/stream-jobs` (component `stream-jobs`, namespace `streams`) runs every stream listed in the profile:

```yaml
streaming:
  backend: strimzi
  jobs: [purchases_demo]
```

1. A hook registers the stream's schema and creates its topics. If the registry refuses the schema, the deploy fails and running jobs are left alone; `kubectl -n streams logs job/stream-jobs-prepare` says why.
2. The files in `streaming/<name>` go in as a ConfigMap, so a new or changed stream needs no new image. Only runner changes (`src/lakehouse/streaming`) do.
3. The Flink operator starts or upgrades the job. Upgrades keep its state (`last-state`), and a savepoint is taken every 6 hours, 10 kept.

Each job has its own Kafka user, which can read only its topic and write only its dead-letter topic, and catalog level `ingest` (namespace `bronze` only).

`make stream-up` and `stream-down` deploy the same chart with one stream more or less. They do not change the profile, so the next `make up` goes back to `streaming.jobs`. After adding a job to the profile, run the whole `make up`, not `COMPONENT=stream-jobs`: the platform and Kafka releases create its credentials.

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

3. Edit `schema.avsc`. Supported field types: `string`, `long`, `int`, `double`, `boolean`, `timestamp-millis`, and `["null", <type>]`. Names may not start with `_`. Anything else fails `make validate`.
4. Edit `bronze.sql`: a single `SELECT ... FROM events`, without `INSERT` or a trailing statement. `events` has every schema field plus `_kafka_topic`, `_kafka_partition`, `_kafka_offset` and `_ingested_at`, and the `SELECT` must keep those four (rule S9). A `timestamp-millis` field arrives as epoch milliseconds: convert it with `TO_TIMESTAMP_LTZ(col, 3)`. Quote reserved words with backticks (`` `sequence` ``).
5. `make validate`, then `make stream-up NAME=<name>`, or add it to `streaming.jobs` and `make up`.

The sink table is created from the columns `bronze.sql` selects, marked `lakehouse.maintenance.class=streaming` so [maintenance](maintenance.md) compacts it hourly.

`make stream-send` produces synthetic **purchases**, so it fits only a schema with those fields. For another schema, publish from your own producer in the Confluent wire format (a zero byte, the 4-byte schema id, the Avro body) with the settings in Secret `lakehouse-streaming`, and the newest schema of subject `<topic>-value`. Producers do not register schemas.

## Change a stream

- **Add a column:** add the field to `schema.avsc` with a default (`{"name": "channel", "type": ["null", "string"], "default": null}`) and select it in `bronze.sql`. The job adds the column to the table; older rows have NULL, and records written with the old schema get the default.
- **Remove a column from the `SELECT`:** it stays in the table and is NULL from then on.
- **Change a type or rename:** not supported. Use a new column, or a new stream and table.
- **Change `checkpoint_seconds`:** just redeploy.

## Rules for the SQL

- Keep bronze as delivered: add columns, convert types, but do not filter or de-duplicate.
- Stateless only. Joins, aggregations and windows need state, TTLs and upgrade testing that the runner does not provide yet.

## When it does not work

| Symptom | Look at |
|---|---|
| Deploy fails on `stream-jobs-prepare` | `kubectl -n streams logs job/stream-jobs-prepare`: the registry refused the schema, or Kafka was not reachable within 8 minutes |
| Job stays `CREATED` | `kubectl -n streams get pods`: a `Pending` TaskManager means not enough CPU or memory. Startup takes 2–3 minutes |
| Job restarts | `kubectl -n streams logs deploy/<name-with-dashes>`. It also restarts while the schema registry is down and it needs a schema it has not read yet |
| A `FlinkStateSnapshot` will not delete | Its job is gone, and the operator needs it to remove the savepoint. Start the stream again, or set `spec.savepoint.disposeOnDelete: false` on the snapshot, which keeps the files |
| No rows | Records in the `.dlq` topic mean they were not framed Avro, or their schema id is unknown or not an Avro schema |
| `make validate` fails on `streams` | The message names the file and the problem |

The deployment turns off PyFlink's environment logging, which would otherwise print the catalog and Kafka credentials. Keep that setting in `charts/stream-jobs`.
