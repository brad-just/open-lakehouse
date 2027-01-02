# How to create a Flink job

A stream is a directory under `streaming/`, the way a batch pipeline is a directory under `pipelines/`. One job reads the topic once and writes bronze and, if you want it, silver; dbt builds gold on top. You write no Python and no DDL: the shared runner (`src/lakehouse/streaming/job.py`) does the rest. Design and rules: [streaming.md](streaming.md).

> **Status:** proven on the `local` profile only. Cloud profiles need an image their cluster can pull and are untested ([phase 4](streaming.md#roadmap)).

## Batch and streaming side by side

| | Batch ([pipelines.md](pipelines.md)) | Streaming |
|---|---|---|
| Definition | `pipelines/<name>/pipeline.yaml` | `streaming/<name>/stream.yaml` |
| Input contract | the Airbyte connector | `schema.avsc` (Avro) |
| Transform | `dbt/models/<name>/**/*.sql` | `bronze.sql` and `silver.sql`, one `SELECT` each; gold in `dbt/models/<name>/gold` |
| Runs | on a schedule | continuously, when listed in the profile's `streaming.jobs`; gold on `dbt.schedule` |
| Demo | `faker_demo` | `purchases_demo` |
| Layers written | bronze, silver, gold | Flink: bronze, silver. dbt: gold |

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

```bash
make sql Q="select count(*), count(distinct event_id) from iceberg.silver.purchases_demo"
```

Rows appear once per checkpoint (10 s). Bronze keeps duplicates that the producer sends, because it records what was delivered; silver has one row per `event_id`. Malformed records go to `events.purchases.dlq`.

Gold (`iceberg.gold.purchases_demo_hourly`) is built by the Airflow DAG `stream_purchases_demo`, hourly at :45. Like every new DAG it starts paused; unpause it once silver exists. On the 12 GB VM, stop the stream before starting Airflow: the rows it wrote stay.

```bash
cd tests/smoke && uv run pytest tests/test_40_streaming.py
```

The job checks skip when no stream is deployed. The slow ones measure freshness, upgrade the job from a savepoint, and kill the TaskManager and the JobManager while events arrive.

```bash
make stream-down NAME=purchases_demo
```

`stream-down` removes the job. Its topics, Iceberg table, checkpoints and registered schema stay. Started again, it continues from its last committed Kafka offsets, not from its Flink state: those lag by up to a checkpoint, so the last seconds are written to bronze twice, and silver forgets which events it has seen. To avoid both, set the offsets as in [the handover](#when-the-old-state-does-not-fit), or upgrade the job instead of removing it.

## How a job is deployed

`charts/stream-jobs` (component `stream-jobs`, namespace `streams`) runs every stream listed in the profile:

```yaml
streaming:
  backend: strimzi
  jobs: [purchases_demo]
```

1. A hook registers the stream's schema and creates its topics. If the registry refuses the schema, the deploy fails and running jobs are left alone; `kubectl -n streams logs job/stream-jobs-prepare` says why.
2. The files in `streaming/<name>` go in as a ConfigMap, so a new or changed stream needs no new image. Only runner changes (`src/lakehouse/streaming`) do.
3. The Flink operator starts or upgrades the job. Upgrades stop the job with a savepoint and continue from it; a job too unhealthy for that continues from its last checkpoint. A savepoint is also taken every 6 hours, 10 kept.

Each job has its own Kafka user, which can read only its topic and write only its dead-letter topic, and catalog level `stream` (creates and appends to tables in `bronze` and `silver`, drops none).

`make stream-up` and `stream-down` deploy the same chart with one stream more or less. They do not change the profile, so the next `make up` goes back to `streaming.jobs`. `stream-up` also runs `polaris-init` from a freshly built image, so a cluster set up by an older version gets the access level the jobs need. After adding a job to the profile, run the whole `make up`, not `COMPONENT=stream-jobs`: the platform and Kafka releases create its credentials.

**Updating an existing cluster with `make up`:** rebuild the images first, `make images load-images up`. With an old `bench` image, `polaris-init` succeeds without creating access level `stream`, and the jobs cannot log in to the catalog.

## Add your own stream

1. `cp -r streaming/purchases_demo streaming/<name>`. The name is lowercase letters, digits and `_`.
2. Edit `stream.yaml`:

   | Key | Meaning |
   |---|---|
   | `name` | Must equal the directory |
   | `source.topic` | Kafka topic. Bad records go to `<topic>.dlq` |
   | `source.schema` | Avro file in the same directory |
   | `sink.table` | `bronze.<table>`. One writer per table; names starting with a pipeline's name belong to Airbyte |
   | `silver.table` | Optional. `silver.<table>`, written from `silver.sql` |
   | `silver.deduplicate.key` | Optional. Fields that identify an event; they may not be optional in the schema |
   | `silver.deduplicate.window_minutes` | 1–1440, default 60. Repeats within this time of the first arrival are dropped, later ones get through. The job remembers every key for this long |
   | `dbt.schedule`, `dbt.select` | Optional. When Airflow runs `dbt build --select tag:<name>` (or `select`) |
   | `checkpoint_seconds` | 5–30. How often new rows become visible; shorter means more small files |

3. Edit `schema.avsc`. Supported field types: `string`, `long`, `int`, `double`, `boolean`, `timestamp-millis`, and `["null", <type>]`. Names may not start with `_`. Anything else fails `make validate`.
4. Edit `bronze.sql`: a single `SELECT ... FROM events`, without `INSERT` or a trailing statement. `events` has every schema field plus `_kafka_topic`, `_kafka_partition`, `_kafka_offset` and `_ingested_at`, and the `SELECT` must keep those four (rule S9). A `timestamp-millis` field arrives as epoch milliseconds: convert it with `TO_TIMESTAMP_LTZ(col, 3)`. Quote reserved words with backticks (`` `sequence` ``).
5. Edit `silver.sql`, or delete it together with the `silver` block. Also a single `SELECT`, row by row, from `deduplicated` (or from `events` without `silver.deduplicate`). It has the same columns as `events`.
6. For gold, add `dbt/models/<name>/` (a source for the silver table with `config: {tags: [<name>]}`, or its tests never run, `gold/*.sql`, `schema.yml`) and a block in `dbt/dbt_project.yml`, as for a [pipeline](pipelines.md#adding-a-pipeline). Models must cope with a repeated key: silver drops repeats only within the window.
7. `make validate`, then `make stream-up NAME=<name>`, or add it to `streaming.jobs` and `make up`.

Each table is created from the columns its SQL selects, marked `lakehouse.maintenance.class=streaming` so [maintenance](maintenance.md) compacts it hourly.

`make stream-send` produces synthetic **purchases**, so it fits only a schema with those fields. For another schema, publish from your own producer in the Confluent wire format (a zero byte, the 4-byte schema id, the Avro body) with the settings in Secret `lakehouse-streaming`, and the newest schema of subject `<topic>-value`. Producers do not register schemas.

## Change a stream

- **Add a column:** add the field to `schema.avsc` with a default (`{"name": "channel", "type": ["null", "string"], "default": null}`) and select it in `bronze.sql`. The job adds the column to the table; older rows have NULL, and records written with the old schema get the default.
- **Remove a column from the `SELECT`:** it stays in the table and is NULL from then on.
- **Change a type or rename:** not supported. Use a new column, or a new stream and table.
- **Change `checkpoint_seconds`:** just redeploy.
- **Change `silver.sql`, or the de-duplication window:** just redeploy. Rows already in silver stay as they are. A new window also applies to events seen before the change, except those already forgotten.
- **Add silver to a stream that runs:** just redeploy, if the running job logged `operator IDs` when it started (its JobManager log). Silver starts with the events that arrive from then on; it is not filled from bronze. A job from before 2027-01-02 has no fixed IDs and needs the handover below.
- **Change `silver.deduplicate.key`, rename or remove a table:** the old state no longer fits, so it needs the handover.

### When the old state does not fit

Flink matches saved state to operators by ID, and the runner derives the IDs from what an operator is for (`src/lakehouse/streaming/operator_ids.py`). If the new version has no operator for some of the state, the job refuses to start: `Cannot map checkpoint/savepoint state for operator ...`. Nothing is lost or repeated by that, and events wait in Kafka. (`There is no operator for the state ...` is a milder case: an upgrade from the last checkpoint after the SQL changed. Restore that checkpoint by hand as below, with the **new** version.) **Do not set `allowNonRestoredState`:** it also skips files that were written but not yet committed, which loses those events.

If you already tried to upgrade, first go back: deploy the previous version and restore it from its last checkpoint. The operator does not do this by itself once a job has failed (`Manual restore required`). `<job>` is the stream's name with dashes; the newest `chk-<n>` directory under `flink/<name>/checkpoints/` is the one to use.

```bash
kubectl -n streams patch flinkdeployment <job> --type merge -p '{"spec":{"job":{"initialSavepointPath":"s3://lakehouse/flink/<name>/checkpoints/<id>/chk-<n>","savepointRedeployNonce":1}}}'
```

Use a number for `savepointRedeployNonce` that was not used before. Then hand over from the running old job to a new one without its state:

1. Stop it with a savepoint. Everything it has read is then committed to its tables.

   ```bash
   kubectl -n streams patch flinkdeployment <job> --type merge -p '{"spec":{"job":{"upgradeMode":"savepoint","state":"suspended"}}}'
   ```

   Wait until `kubectl -n streams get flinkdeployment` shows `SUSPENDED`.
2. Find where it stopped, for every partition. Flink's committed offsets are **not** good enough: in the test they were 466 events behind.

   ```bash
   make sql Q="select _kafka_partition, max(_kafka_offset) + 1 from iceberg.bronze.<table> group by 1"
   ```

3. Set the offsets, with one `--offset` per partition (0 for one without rows):

   ```bash
   uv run python -m lakehouse.streaming.client_pod set-offsets -m lakehouse.streaming.topics commit --group flink-<job> --offset 0=<next> <topic> | kubectl apply -f -
   ```

   Check it with `kubectl -n lakehouse-bench logs set-offsets`, then delete the pod.
4. `make stream-down NAME=<name>`, then `make stream-up NAME=<name>` with the new version. For a job in the profile, take it out of `streaming.jobs`, `make up`, put it back, `make up`.

Bronze has every event once. Silver has forgotten what it had seen, so repeats of events from the last window get through once; gold de-duplicates again and is not affected. Undecodable records at the very end may reach the dead-letter topic twice.

## Rules for the SQL

- Keep bronze as delivered: add columns, convert types, but do not filter or de-duplicate.
- Silver is row-level: rename, cast, filter, mask. Joins, aggregates and windows belong in dbt; `make validate` refuses them in `silver.sql`.
- De-duplication is declared in `stream.yaml`, not written in SQL, so that it always has a state TTL and a fixed operator ID.

## When it does not work

| Symptom | Look at |
|---|---|
| Deploy fails on `stream-jobs-prepare` | `kubectl -n streams logs job/stream-jobs-prepare`: the registry refused the schema, or Kafka was not reachable within 8 minutes |
| `Manual restore required` in the job's status | The new version failed on start: see [when the old state does not fit](#when-the-old-state-does-not-fit) |
| `UnstableOperatorError` in the JobManager log | The SQL needs an operator that may keep state and has no fixed ID. Keep `bronze.sql` and `silver.sql` to row-level work. The job checks this before it creates or changes a table |
| Job stays `CREATED` | `kubectl -n streams get pods`: a `Pending` TaskManager means not enough CPU or memory. Startup takes 2–3 minutes |
| Job restarts | `kubectl -n streams logs deploy/<name-with-dashes>`. It also restarts while the schema registry is down and it needs a schema it has not read yet |
| A `FlinkStateSnapshot` will not delete | Its job is gone, and the operator needs it to remove the savepoint. Start the stream again, or set `spec.savepoint.disposeOnDelete: false` on the snapshot, which keeps the files |
| No rows | Records in the `.dlq` topic mean they were not framed Avro, or their schema id is unknown or not an Avro schema |
| `make validate` fails on `streams` | The message names the file and the problem |

The deployment turns off PyFlink's environment logging, which would otherwise print the catalog and Kafka credentials. Keep that setting in `charts/stream-jobs`.
