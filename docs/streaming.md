# Stream processing: design and roadmap

**Status: phases 1 (platform), 2 (bronze) and 3 (silver) are built and proven on the `local` profile; every other profile leaves streaming off.** On the 4 CPU / 12 GB VM, `pipeline_faker_demo` passed with the streaming services running, no stream job and Superset at 0 (2026-12-31, 16 minutes). Sections marked _planned_ describe later phases.

## Goal and non-goals

Add a continuous path into the lakehouse with **freshness of seconds**: events → Kafka → Flink → Iceberg (Polaris) → Trino / Superset.

**Latency target:** for tables Flink writes, 95% of events are queryable in Trino within **30 seconds** of reaching Kafka, at a 10-second checkpoint interval. The number is a working assumption to confirm. It does not apply to tables dbt builds; those follow their schedule.

Not goals: serving within a few seconds or less (an Iceberg commit per checkpoint cannot do that reliably; it needs a separate serving store, which is not designed here), replacing Airbyte for batch sources, replacing dbt for modelling, or keeping Kafka as the system of record (Kappa).

## Decision

- **Broker:** Apache Kafka in KRaft mode, run by the Strimzi operator. Kafka 4.x has no ZooKeeper mode. Apache-licensed.
- **Engine:** Apache Flink, run by the Apache Flink Kubernetes Operator, one application cluster per job (`FlinkDeployment`), matching how Spark runs per-job pods.
- **Sink:** Iceberg through the Polaris REST catalog.

- **Job language:** PyFlink (Python 3.12) with Flink SQL for the transforms.

**Why Flink rather than Spark Structured Streaming.** At a seconds-level target, event-by-event processing and checkpoint-driven commits fit better than micro-batches, and Flink has stronger event-time and state handling and a clearer path to change data capture. It costs a new operator, image and memory. Phase 0 is the gate: if Flink does not fit the VM or cannot meet the latency target, revisit this.

## Layer patterns

| Pattern | Flink writes | Batch (dbt) writes | Use when |
|---|---|---|---|
| A. Stream in, batch refine | bronze | silver, gold | Only bronze needs to be fresh. The first build step |
| B. Stream through silver | bronze, silver | gold | Streaming sources whose silver must be seconds fresh |
| C. Selective streaming gold | bronze, silver, a named gold table | the rest of gold | A named consumer needs an aggregate within seconds |
| D. Kappa (replay from the log) | everything | nothing | **Rejected**: long retention, costly backfills and logic changes |

**Target: B, built by way of A.** A scheduled dbt run cannot give seconds, so streaming sources need silver from Flink. C needs a written justification per table.

In pattern B, **one job reads Kafka once and writes both bronze and silver** (a Flink statement set). Do not build silver by reading the bronze table back: that waits for two commits. The two table commits are not atomic with each other.

```
producers ─► Kafka ─► Flink job ─┬─► iceberg.bronze (raw)
                                 └─► iceberg.silver (pattern B) ─► dbt ─► iceberg.gold ─► Superset
Airbyte ─► iceberg.bronze ─► dbt ─► iceberg.silver ─► dbt ─► iceberg.gold
Spark, scheduled by Airflow: compaction and snapshot expiry
```

## Rules

These apply to every streaming job. "Check" says how each is enforced; where it says review, nothing automatic enforces it.

| ID | Rule | Why | Check |
|---|---|---|---|
| S1 | One writer per table. A table is written by Flink **or** dbt **or** Airbyte | Concurrent writers cause commit conflicts and unclear ownership | `make validate` (`StreamCheck`): bronze and silver, against other streams, Airbyte pipelines and dbt models |
| S2 | Writes are append-only. Upsert / equality deletes need their own design review | Equality deletes add read cost and maintenance | the stream spec has no upsert option and refuses unknown keys |
| S3 | Checkpoint interval 5–30 seconds (start at 10). It is the Iceberg commit interval | It sets the latency floor; shorter means more small files, snapshots and catalog commits | `make validate`: bounds in the spec model |
| S4 | Checkpoints, savepoints and HA metadata live outside `warehouse/`, under `flink/<job>/` | Table maintenance must never delete job state | the chart generates the path; `make validate` (`StreamStateCheck`) and the chart's value schema check its root |
| S5 | Stateful jobs use `upgradeMode: savepoint` with Kubernetes HA and periodic savepoints | Upgrades and restarts keep offsets and state. `last-state` refuses a job whose SQL changed, even if only a stateless step did (phase 3) | fixed in `charts/stream-jobs` |
| S6 | Every stateful operator has a state TTL and a stable `uid` / table alias | Unbounded state grows forever; unstable IDs break restore | The runner names every operator that keeps state (`operator_ids.py`) and refuses to start with one it does not know; the spec sets the de-duplication window, 1 hour by default. Test restores after every version upgrade |
| S7 | Schemas are declared in git and registered. No automatic evolution | Producers must not silently change tables | `make validate`: `AvroSchema` model, one schema per topic. Deploy: the registry refuses incompatible schemas, which stops it |
| S8 | Unparseable records go to a dead-letter topic `<topic>.dlq`; they never fail the job or vanish | Replayable errors | smoke test sends bad records |
| S9 | Bronze keeps `_kafka_topic`, `_kafka_partition`, `_kafka_offset`, `_ingested_at` | Traceability and de-duplication downstream | the runner provides them; `make validate` requires `bronze.sql` to select them |
| S10 | Iceberg snapshot retention exceeds the longest job outage recovered automatically (start at 24 hours); Kafka retention is longer (start at 7 days) | Recovery replays from Kafka, and the sink reads its last committed checkpoint from snapshot metadata. Longer retention bloats metadata at 10-second commits | unit test compares the two settings (`charts/kafka` `retentionHours`, maintenance `RETENTION`) |
| S11 | Each job uses the lowest catalog access level that works, and Kafka credentials of its own | Least privilege | `charts/kafka`: one user per job, limited to its topics and group; catalog level `stream` (writes `bronze` and `silver`, drops nothing) |
| S12 | Flink, the Kafka connector and the operator are upgraded as one set. Iceberg is one release across Flink, Spark, Trino and Polaris | They are tightly version-coupled | `make validate` (`VersionCheck`): Flink and Spark images, PyFlink, job chart, operator repository. Trino and Polaris: review |

**Silver in Flink (pattern B)** is limited to row-level work: parsing, casting, filtering, masking, de-duplication on a key within the state TTL, and enrichment from small reference tables. Duplicates that arrive later than the TTL get through, so gold models must not assume silver keys are unique forever. Multi-way joins, slowly changing history and backfills stay in dbt.

## Table maintenance

A 10-second checkpoint can create up to **8,640 snapshots a day per table**, and at least as many small files. Maintenance covers every table in the platform and is designed in [maintenance.md](maintenance.md). Streaming tables use its `streaming` class (hourly, 24-hour snapshot retention), and it **must be running before the first streaming job**.

## Synthetic event source

For testing, `lakehouse-events` publishes purchases to stdout or Kafka:

```bash
make events ARGS='--count 5 --rate 0'
make events ARGS='--count 6000 --rate 100 --bootstrap-servers localhost:9092 --duplicate-rate 0.02 --late-rate 0.05 --malformed-rate 0.01'
```

| Field | Meaning |
|---|---|
| `event_id`, `run_id`, `sequence` | `sequence` has no gaps within a run, so loss is detectable; duplicates repeat an `event_id` |
| `event_time` | Purchase time; late events are backdated up to 10 minutes |
| `user_id` (key), `product_id` | 1–500 and 1–100 |
| `quantity`, `amount_cents` | Integer amounts |

The contract is `PurchaseEvent` in `src/lakehouse/streaming/events.py`. The same `--seed` gives the same values (run ID and timestamps aside). Without `--avro` it sends JSON. Checked on 2026-12-28 against `apache/kafka:4.3.0`: 500 records sent, 500 consumed, with the reported duplicate and malformed counts and no sequence gaps.

## Schema registry

Decided 2026-12-30: Apicurio Registry with Avro. Component `schema-registry` (`charts/schema-registry`, image 3.3.7), storing schemas in PostgreSQL.

- **Product:** [Apicurio Registry](https://www.apicur.io/registry/) 3.x, Apache-2.0, storing schemas in PostgreSQL, so it uses the existing `postgres` contract. It serves the Confluent API at `/apis/ccompat/v7`. Alternative: Karapace (Apache-2.0, stores in Kafka). Confluent Schema Registry is under the Confluent Community License.
- **Format:** Avro. Flink's built-in registry format is `avro-confluent`; no JSON Schema registry format was found.
- **Source of truth:** `streaming/<name>/schema.avsc` in git, registered under `<topic>-value`. The `stream-jobs` chart registers it before every deploy; producers only look it up.
- **Compatibility:** `BACKWARD_TRANSITIVE` for every subject, set by a chart hook: new fields need defaults, anything else is refused with HTTP 409. A table schema change is still a reviewed change to the stream (S7).
- **Platform:** a small local chart, because we found no official Helm chart. `registry-url` is in Secret `lakehouse-streaming`. The registry has no authentication yet.
- **Producer:** `lakehouse-events --avro` sends Avro with the topic's newest registered schema. Its malformed records stay, to exercise the dead-letter path.

**Dead letters (S8).** The Flink SQL Kafka connector has no dead-letter option. JSON can only skip bad records (losing them), and no skip option was found for `avro-confluent`, so one bad record would fail the job. So the job reads raw bytes, decodes in a PyFlink function and routes failures to `<topic>.dlq` (proven in phase 0).

## How it fits the platform

Turn it on with the profile setting, then `make up`:

```yaml
streaming:
  backend: strimzi   # none (default) | strimzi
```

| Component | Namespace | What it is |
|---|---|---|
| `strimzi` | `strimzi` | Operator 1.4.0, watching namespace `kafka` |
| `kafka` | `kafka` | `charts/kafka`: Kafka 4.3.1 (KRaft) and one `KafkaUser` per consumer. Topics are not created on first use |
| `schema-registry` | `schema-registry` | `charts/schema-registry`: Apicurio 3.3.7 on PostgreSQL |
| `flink-operator` | `flink-operator` | Operator 1.16.1, watching `streams`; webhook off |
| `stream-jobs` | `streams` | `charts/stream-jobs`: one `FlinkDeployment` per name in `streaming.jobs`, after a hook registered its schema and topics ([flink-jobs.md](flink-jobs.md#how-a-job-is-deployed)) |

- All five declare `requires: {streaming: [strimzi]}`, so with `none` nothing renders: no namespace, database or Secret.
- Clients read Secret `lakehouse-streaming` ([contracts.md](contracts.md)); `KafkaConnection` in `src/lakehouse/streaming` turns it into client and Flink settings.
- Setting `none` again does not uninstall anything already deployed. Helm installs the Strimzi and Flink CRDs once and never upgrades them.
- Known gaps: the broker listener has SCRAM authentication but no TLS; the registry has no authentication, so any client in the cluster could register a schema.
- Requests on `local`: about 1.9 GiB. **On the 12 GB VM a running stream leaves no room for the hourly maintenance job** (its executor stayed `Pending` at 93% of memory requested), nor for Airbyte.

Catalog grants are per namespace, so a `silver` writer could technically touch dbt's silver tables. S1 is what protects them.

PyFlink 2.3 documents Python 3.9–3.12 and this repo requires 3.12 or newer, so **3.12** is the interpreter. The repo cannot move to 3.13 for this package until PyFlink supports it.

## Version set

Checked on 2026-12-28; the set below ran together in phases 0 and 1.

| Part | Version | Basis |
|---|---|---|
| Apache Flink | 2.3 | Supported by both the operator and Iceberg below. Flink 2.4 exists, but Iceberg 1.12.0 lists no runtime for it |
| Flink Kubernetes Operator | 1.16.1 | [Flink downloads](https://flink.apache.org/downloads/) |
| Iceberg Flink runtime | 1.12.0 (`iceberg-flink-runtime-2.3`) | [Iceberg releases](https://iceberg.apache.org/releases/) |
| Strimzi / Kafka | 1.4.0 / 4.3.1 | [Strimzi downloads](https://strimzi.io/downloads/); tested on Kubernetes 1.32–1.37 |
| Flink Kafka connector | 5.1.0-2.3 | [Flink downloads](https://flink.apache.org/downloads/) lists 5.1.0 for 2.2.x and 2.3.x |

**One Iceberg release: 1.12.0.**

| Component | How it gets Iceberg 1.12.0 |
|---|---|
| Polaris 1.10.0 (deployed) | Built against it |
| Trino 484 (chart 1.45.0) | Bundles it |
| Spark (`docker/spark`, Java 17) | Pinned by `ICEBERG_VERSION` |
| Flink (`docker/flink`) | `iceberg-flink-runtime-2.3` 1.12.0 |

Outside this set: PyIceberg (`bench`, `load-file`) has its own version numbers, and Airbyte's destination connector ships its own library. Those are tested for compatibility, not matched. When one component needs a newer Iceberg, upgrade the set together, or record here why not.

Tested on 2026-12-28 on `local`: Trino wrote a table; Spark read it, appended, compacted, rewrote manifests and expired snapshots; Trino then read, inserted, deleted and optimized it. Superset queried Trino. Not tested: Airbyte and Airflow/dbt against Trino 484, benchmarks, cloud profiles.

The Flink operator publishes its chart under a per-release archive URL, so bumping it means changing the repository URL too, and Renovate may not do it.

## Phase 0 spike results (2026-12-29)

The spike code was throwaway and has been removed (one unauthenticated broker, an in-memory registry, `admin` catalog level); `streaming/purchases_demo` carries the design forward. Run on the `local` profile: Flink 2.3.1, operator 1.16.1, Iceberg 1.12.0, Kafka connector 5.1.0-2.3, Kafka 4.3.0, Apicurio 3.3.7, PyFlink on Python 3.12, 10 s checkpoint, 100 events/s.

| Exit criterion | Result |
|---|---|
| PyFlink job writes a Polaris table | Passed. Avro from the registry, decoded in a Python function |
| Trino and Spark read it | Passed |
| Spark compacts it while the job writes | Passed: 15 files into 1, maintenance reported 0 failures and the job kept running. Nothing was old enough to expire |
| Bad record reaches the dead-letter topic | Passed |
| Kafka connector confirmed | Passed |
| Latency, produce to queryable in Trino | **p95 11 s** (p50 6.5 s), unchanged during compaction. Target is 30 s |
| Loss and duplicates | 45,300 records: every valid one in the table exactly once, including after the TaskManager was deleted |

Memory in use: JobManager 0.6 GiB, TaskManager 0.9 GiB, operator 0.36 GiB. The test broker used 0.65 GiB and registry 0.28 GiB.

Findings to carry into phases 1 and 2:
- **Recovery misses the latency target.** After the TaskManager was deleted, p95 was 92 s (max 100 s) over the following four minutes.
- **The dead-letter topic is at-least-once:** one record appeared twice after the restart. Consumers must tolerate that, or the sink needs transactions.
- **Flink logs credentials.** PyFlink logs the whole environment at `INFO`, including the catalog credential. The job chart sets `org.apache.flink.client.python.PythonEnvUtils` to `WARN` and `enableServiceLinks: false`.
- **Startup is slow:** about 2–3 minutes to `RUNNING` at half a CPU. The 4-CPU VM could not schedule one CPU each for JobManager and TaskManager, with Airbyte, Airflow and Superset scaled down.
- Jars needed beyond the base image: Iceberg runtime and AWS bundle, Kafka SQL connector, `hadoop-client-api`, `hadoop-client-runtime`, `commons-logging`, and the S3 filesystem plugin. The base image has no Python.
- The operator installs from `https://archive.apache.org/dist/flink/flink-kubernetes-operator-1.16.1/` with its webhook off.

Performance in normal running was accepted on 2026-12-29. The recovery figure is noted, not a blocker.

Possible next steps:

| Finding | Option | Phase |
|---|---|---|
| Slow recovery (p95 208–417 s in phase 2, 119–249 s in phase 3) | Measure where the time goes, then a standby TaskManager, task-local recovery or faster operator restarts | 4 |
| Slow startup, tight CPU | Size requests per profile; check the job fits the `ci` profile | 1 |
| At-least-once dead letters | Documented here; use a transactional sink only if one needs it | 2 |
| Credentials in logs | Done: both settings are in the job chart | 2 |
| Measured at 100 events/s only | Raise the rate until latency or memory limits it | 4 |

A demo stream built on these results is in `streaming/purchases_demo` ([how to write a job](flink-jobs.md)); it ran on the local cluster on 2026-12-30 and passed the streaming smoke checks (`tests/smoke/tests/test_40_streaming.py`).

Not covered in phase 0: Strimzi, authentication and TLS, a silver table, upgrades from a savepoint, JobManager loss (no HA), cloud storage, higher event rates.

## Phase 1 results (2026-12-30)

On `local`, deployed with the same `helmfile apply` that `make up` runs:

- The round-trip smoke test registers a schema, produces and consumes 20 Avro records with the contract's credentials, and shows that an incompatible schema and a wrong password are refused.
- The demo stream ran on the platform: its three smoke checks passed, and 3,000 more events arrived exactly.
- Schemas survived a registry restart. A job deleted and recreated without its state continued from its committed offsets, with no rows repeated in one trial. That is weaker than `last-state` (phase 2).
- `aws` and `azure` render unchanged; `ci` differs only in SeaweedFS keys generated at random on each render.

Not tested: more than one broker, a Kafka restart under load, upgrades, `ci` with streaming on, any cloud profile.

## Phase 2 results (2026-12-31)

On `local`, with Airbyte, Airflow and Superset at 0, 100 events/s, 10 s checkpoints:

| Exit criterion or rule | Result |
|---|---|
| Visible in Trino within 30 s (p95) | **Passed: p95 21 s**, p50 17 s, from creating an event to the commit (986 rows). Phase 0 measured 11 s by another method |
| Killing the TaskManager loses and duplicates nothing | Passed: 5,936 of 5,936 rows, one per Kafka offset |
| The same for the JobManager (high availability) | Passed: 5,936 of 5,936 |
| Bad record reaches the dead-letter topic | Passed |
| Upgrade keeps state, and adds a column (S5, S7) | Passed: a field added to the schema and `bronze.sql` while 30,000 events arrived. The job restored its last checkpoint; all 29,685 valid records landed once |
| Refused schema stops the deploy (S7) | Passed: HTTP 409, the release rolled back and the running job was untouched |
| Savepoint | Passed when triggered by hand. The 6-hour schedule has not been observed |
| Least privilege (S11) | Passed: a job's user sees only its two topics; the job creates and alters its table with catalog level `ingest` |

**Recovery is slow on this VM, and slower than in phase 0.** Events sent around the failure were late by p95 208 s (TaskManager) and 417 s (JobManager); the 30-second target holds only in normal running. After the JobManager was killed, its replacement spent about 85 s in the PyFlink program before the job was restored. An upgrade took about 7 minutes end to end, including an image build.

Not tested: a node loss (there is one node), more than one job at once, `ci` with streaming on, any cloud profile.

## Phase 3 results (2027-01-01)

On `local`, with Airbyte, Airflow and Superset at 0 and 10 s checkpoints. The demo job writes bronze, silver and dead letters from one read of Kafka:

| Exit criterion or rule | Result |
|---|---|
| One read of Kafka | Passed: the running job has one Kafka source |
| Silver has one row per event, bronze has every delivery | Passed |
| Freshness, event to commit (p95) | **11.2 s to silver, 11.6 s to bronze** (phase 2: 21 s to bronze) |
| Upgrade from a savepoint keeps the de-duplication state | Passed: a repeat sent after the upgrade did not reach silver |
| Killing the TaskManager or the JobManager | Passed: nothing lost or repeated in bronze or silver. Events around the failure were late by p95 119 s and 249 s (phase 2: 208 s and 417 s, same measure) |
| Changing `silver.sql` on a running job (a filter and a column) | Passed: it restored its checkpoint, 1,000 repeated events stayed out of silver, and new rows have the column. No event arrived during that switch |
| Adding silver to a running bronze-only job with fixed operator IDs | Passed with events arriving: 17,818 of 17,818 deliveries in bronze once, and silver has every event from the switch on. **It first failed:** the chart's `last-state` upgrade also wanted a stateless step back that adding silver had renumbered. Upgrades now go through a savepoint (S5) |
| Upgrading a **phase 2** job in place | **Refused by Flink**, as it should be: phase 2 jobs have no fixed operator IDs, so their state does not fit. Going back to the old version lost and repeated nothing |
| Handing over such a job without its state | Passed, three times, with events arriving: every delivery in bronze once (8,903, 23,742 and 23,742). Steps: [flink-jobs.md](flink-jobs.md#when-the-old-state-does-not-fit) |
| Access level `stream` (S11) | Passed: writes `bronze` and `silver`, refused in `gold`, cannot drop a table |
| Hourly maintenance covers silver | Passed, from its schedule: 61 files became 1, all 65,228 rows kept. No stream was running |
| dbt gold on a schedule | Passed: Airflow ran it at 05:45 UTC by itself in about a minute. All 65,228 events counted once; purchases, units and revenue equal silver |

Single measurements on a small VM: compare them with phase 2 as an indication, not a benchmark. A job that fails while starting needs a [restore by hand](flink-jobs.md#when-the-old-state-does-not-fit); the operator does not go back by itself.

Not tested: a node loss, more than one job at once, a key set larger than an hour of demo events, `ci` with streaming on, any cloud profile.

## Roadmap

Each phase is one or more pull requests that keep `make validate` green. A phase is done only when its exit criteria are shown, not assumed.

| Phase | Delivers | Exit criteria |
|---|---|---|
| Prerequisite (done 2026-12-28) | Iceberg 1.12.0 across Spark, Trino and Polaris; batch maintenance checked | Cross-engine test above |
| Maintenance (on since 2026-12-30) | [Policy for all tables](maintenance.md) | Done 2026-12-31: daily run, and hourly run on a streaming table while its job wrote |
| 0. Spike (done 2026-12-29) | Version set, image, footprint | A PyFlink job writes a Polaris table on kind that Trino and Spark read, and Spark compacts it while the job writes; measured memory and produce-to-query latency recorded here; Kafka connector confirmed; a bad Avro record reaches a dead-letter topic |
| 1. Platform (done 2026-12-30) | `strimzi`, `kafka`, `schema-registry`, `flink-operator`, `streaming` profile key and contract | `make up` with streaming enabled; smoke test registers a schema, produces and consumes a message; other profiles render unchanged |
| 2. Bronze (pattern A) (done 2026-12-31) | Stream spec and schema, runner, job chart, one demo stream fed by `lakehouse-events`, [maintenance](maintenance.md) running, checks S1–S4, S7, S12 | Smoke test: produce → row in `iceberg.bronze` visible in Trino within 30 seconds (p95); killing the TaskManager loses and duplicates nothing; bad record lands in the DLQ |
| 3. Silver (pattern B) (done 2027-01-01) | New catalog level, silver SQL for the demo stream, dbt gold on top | One writer per table verified; upgrade from a savepoint succeeds |
| 4. Cloud and operations | Kafka backends for managed services (MSK, Event Hubs Kafka API: both unverified), S3/ADLS checkpoints, metrics and alerts on checkpoint failures and consumer lag | Deployed to a real account, not only rendered |
| Later | CDC with Debezium, upsert tables, selective streaming gold | Separate design notes |

On the 12 GB local VM, run streaming with Airbyte, Airflow and Superset scaled down, except when testing the maintenance DAG.

## Open questions

- Which real event source comes first? Testing uses the synthetic one.

## References

[Iceberg Flink writes](https://iceberg.apache.org/docs/latest/flink-writes/) · [Iceberg Flink maintenance](https://iceberg.apache.org/docs/latest/flink-maintenance/) · [Flink operator job management](https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-main/docs/custom-resource/job-management) · [Polaris with Flink](https://polaris.apache.org/guides/flink/) · [Flink operator 1.16.0 announcement](https://flink.apache.org/2026/09/15/apache-flink-kubernetes-operator-1.16.0-release-announcement/)

The numeric starting points (checkpoint interval, retention) are engineering judgment, not measurements from this platform.
