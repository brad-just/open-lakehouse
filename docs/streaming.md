# Stream processing: design and roadmap

**Status: accepted direction; no streaming component is deployed yet.** The registry has no Kafka or Flink component. Sections marked _planned_ describe what each roadmap phase must build.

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

These apply to every streaming job. "Check" says how each is enforced; _planned_ checks are deliverables of the phase shown, and until then review is the only enforcement.

| ID | Rule | Why | Check |
|---|---|---|---|
| S1 | One writer per table. A table is written by Flink **or** dbt **or** Airbyte | Concurrent writers cause commit conflicts and unclear ownership | planned, phase 2: `make validate` compares stream sinks with dbt and pipeline tables |
| S2 | Writes are append-only. Upsert / equality deletes need their own design review | Equality deletes add read cost and maintenance | planned, phase 2: spec has no upsert option |
| S3 | Checkpoint interval 5–30 seconds (start at 10). It is the Iceberg commit interval | It sets the latency floor; shorter means more small files, snapshots and catalog commits | planned, phase 2: bounds in the spec model |
| S4 | Checkpoints, savepoints and HA metadata live outside `warehouse/`, under `flink/<job>/` | Table maintenance must never delete job state | planned, phase 2: path is generated, not user input |
| S5 | Stateful jobs use `upgradeMode: last-state` with Kubernetes HA and periodic savepoints | Upgrades and restarts keep offsets and state | planned, phase 2: fixed in the job chart |
| S6 | Every stateful operator has a state TTL and a stable `uid` / table alias | Unbounded state grows forever; unstable IDs break restore | review; SQL plan stability must be tested per upgrade |
| S7 | Schemas are declared in git and registered. No automatic evolution | Producers must not silently change tables | planned, phase 2: pydantic model |
| S8 | Unparseable records go to a dead-letter topic `<topic>.dlq`; they never fail the job or vanish | Replayable errors | planned, phase 2: smoke test with a bad record |
| S9 | Bronze keeps `_kafka_topic`, `_kafka_partition`, `_kafka_offset`, `_ingested_at` | Traceability and de-duplication downstream | planned, phase 2: added by the runner |
| S10 | Iceberg snapshot retention exceeds the longest job outage recovered automatically (start at 24 hours); Kafka retention is longer (start at 7 days) | Recovery replays from Kafka, and the sink reads its last committed checkpoint from snapshot metadata. Longer retention bloats metadata at 10-second commits | planned, phase 2: one setting drives both |
| S11 | Each job uses the lowest catalog access level that works, and Kafka credentials of its own | Least privilege | planned, phase 1 |
| S12 | Flink, the Kafka connector and the operator are upgraded as one set. Iceberg is one release across Flink, Spark, Trino and Polaris | They are tightly version-coupled | planned, phase 2: versions declared once |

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

The contract is `PurchaseEvent` in `src/lakehouse/streaming/events.py`. The same `--seed` gives the same values (run ID and timestamps aside). It currently sends JSON with no registry, no authentication and no TLS. Checked on 2026-12-28 against `apache/kafka:4.3.0`: 500 records sent, 500 consumed, with the reported duplicate and malformed counts and no sequence gaps.

## Schema registry (proposed)

- **Product:** [Apicurio Registry](https://www.apicur.io/registry/) 3.x, Apache-2.0, storing schemas in PostgreSQL, so it uses the existing `postgres` contract. It serves the Confluent API at `/apis/ccompat/v7`. Alternative: Karapace (Apache-2.0, stores in Kafka). Confluent Schema Registry is under the Confluent Community License.
- **Format:** Avro. Flink's built-in registry format is `avro-confluent`; no JSON Schema registry format was found.
- **Source of truth:** `streaming/<name>/schema.avsc` in git. A deploy Job registers it under `<topic>-value`. Producers do not auto-register.
- **Compatibility:** `BACKWARD_TRANSITIVE`: new fields need defaults. A table schema change is still a reviewed change to the stream (S7).
- **Platform:** component `schema-registry` with `uses: [postgres]`; `registry-url` added to Secret `lakehouse-streaming`. A Helm chart was not confirmed; a small local chart is the fallback.
- **Producer:** `lakehouse-events` gains an Avro mode that looks up the schema ID. Its malformed records stay, to exercise the dead-letter path.

**Open risk for S8.** The Flink SQL Kafka connector has no dead-letter option. JSON can only skip bad records (losing them), and no skip option was found for `avro-confluent`, so one bad record would fail the job. Proposed: read the value as raw bytes, decode in a PyFlink function, and route failures to `<topic>.dlq`. Phase 0 must prove this works and meets the latency target.

## How it fits the platform (planned)

| Area | Change |
|---|---|
| Registry | `strimzi` (operator), `kafka` (local chart holding the `Kafka` and `KafkaNodePool` resources), `schema-registry`, `flink-operator` |
| Profile | `streaming.backend: strimzi \| none`; `none` by default, so existing profiles are unchanged |
| Models and checks | Add `streaming` to `Profile`, `Requires` and `uses`; regenerate schemas (`make schemas`) |
| Contract | Secret `lakehouse-streaming` (see [contracts.md](contracts.md)) |
| Storage backends | A file per storage backend for each component that `uses: [storage]` |
| Catalog access | Phase 2 uses `ingest` (bronze only). Phase 3 needs a new level that writes `bronze` and `silver`: `grants_for`, `AccessLevel`, the registry model and `charts/lakehouse-core` |
| Jobs | `streaming/<name>/stream.yaml` plus SQL files, validated by a pydantic model. One generic chart renders a `FlinkDeployment` per directory |
| Runner | A small PyFlink application in `src/lakehouse/streaming` that reads the spec and submits the SQL, built into `docker/flink` with `uv` on Python 3.12 |
| Sizing | `profiles/<env>/values/`; one broker and one TaskManager with one slot per job on `local` |

Catalog grants are per namespace, so a `silver` writer could technically touch dbt's silver tables. S1 is what protects them.

PyFlink 2.3 documents Python 3.9–3.12 and this repo requires 3.12 or newer, so **3.12** is the interpreter. The repo cannot move to 3.13 for this package until PyFlink supports it. Phase 0 must show the image builds and runs.

## Version set

Checked on 2026-12-28. These are candidates, not pins: phase 0 must prove they work together.

| Part | Candidate | Basis |
|---|---|---|
| Apache Flink | 2.3 | Supported by both the operator and Iceberg below. Flink 2.4 exists, but Iceberg 1.12.0 lists no runtime for it |
| Flink Kubernetes Operator | 1.16.1 | [Flink downloads](https://flink.apache.org/downloads/) |
| Iceberg Flink runtime | 1.12.0 (`iceberg-flink-runtime-2.3`) | [Iceberg releases](https://iceberg.apache.org/releases/) |
| Strimzi / Kafka | 1.4.0 / 4.3.x or 4.4.0 | [Strimzi downloads](https://strimzi.io/downloads/); tested on Kubernetes 1.32–1.37 |
| Flink Kafka connector | 5.1.0-2.3 | [Flink downloads](https://flink.apache.org/downloads/) lists 5.1.0 for 2.2.x and 2.3.x; the 2.3 connector docs still say none exists, so confirm the artifact in phase 0 |

**One Iceberg release: 1.12.0.**

| Component | How it gets Iceberg 1.12.0 |
|---|---|
| Polaris 1.10.0 (deployed) | Built against it |
| Trino 484 (chart 1.45.0) | Bundles it |
| Spark (`docker/spark`, Java 17) | Pinned by `ICEBERG_VERSION` |
| Flink (planned) | `iceberg-flink-runtime-2.3` 1.12.0 |

Outside this set: PyIceberg (`bench`, `load-file`) has its own version numbers, and Airbyte's destination connector ships its own library. Those are tested for compatibility, not matched. When one component needs a newer Iceberg, upgrade the set together, or record here why not.

Tested on 2026-12-28 on `local`: Trino wrote a table; Spark read it, appended, compacted, rewrote manifests and expired snapshots; Trino then read, inserted, deleted and optimized it. Superset queried Trino. Not tested: Airbyte and Airflow/dbt against Trino 484, benchmarks, cloud profiles.

Also unverified: the Helm repository locations for both operators. The operator publishes its chart under a per-release archive URL, so Renovate may not bump it.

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
- **Flink logs credentials.** PyFlink logs the whole environment at `INFO`, including the catalog credential. The job chart must set `org.apache.flink.client.python.PythonEnvUtils` to `WARN` and `enableServiceLinks: false`.
- **Startup is slow:** about 2–3 minutes to `RUNNING` at half a CPU. The 4-CPU VM could not schedule one CPU each for JobManager and TaskManager, with Airbyte, Airflow and Superset scaled down.
- Jars needed beyond the base image: Iceberg runtime and AWS bundle, Kafka SQL connector, `hadoop-client-api`, `hadoop-client-runtime`, `commons-logging`, and the S3 filesystem plugin. The base image has no Python.
- The operator installs from `https://archive.apache.org/dist/flink/flink-kubernetes-operator-1.16.1/` with its webhook off.

Performance in normal running was accepted on 2026-12-29. The recovery figure is noted, not a blocker.

Possible next steps, none started:

| Finding | Option | Phase |
|---|---|---|
| Slow recovery | Measure where the time goes, then a standby TaskManager, task-local recovery or faster operator restarts | 4 |
| Slow startup, tight CPU | Size requests per profile; check the job fits the `ci` profile | 1 |
| At-least-once dead letters | Document it for consumers; use a transactional sink only if one needs it | 2 |
| Credentials in logs | Put the log setting and `enableServiceLinks: false` in the job chart | 2 |
| Measured at 100 events/s only | Raise the rate until latency or memory limits it | 4 |

A demo stream built on these results is in `streaming/purchases_demo` ([how to write a job](flink-jobs.md)); it ran on the local cluster on 2026-12-30 and passed the streaming smoke checks (`tests/smoke/tests/test_40_streaming.py`).

Not covered: Strimzi, authentication and TLS, a silver table, upgrades from a savepoint, JobManager loss (no HA), cloud storage, higher event rates.

## Roadmap

Each phase is one or more pull requests that keep `make validate` green. A phase is done only when its exit criteria are shown, not assumed.

| Phase | Delivers | Exit criteria |
|---|---|---|
| Prerequisite (done 2026-12-28) | Iceberg 1.12.0 across Spark, Trino and Polaris; batch maintenance checked | Cross-engine test above |
| Maintenance (built 2026-12-29) | [Policy for all tables](maintenance.md) | Smoke test passes; DAGs not yet running on a schedule |
| 0. Spike (done 2026-12-29) | Version set, image, footprint | A PyFlink job writes a Polaris table on kind that Trino and Spark read, and Spark compacts it while the job writes; measured memory and produce-to-query latency recorded here; Kafka connector confirmed; a bad Avro record reaches a dead-letter topic |
| 1. Platform | `strimzi`, `kafka`, `schema-registry`, `flink-operator`, `streaming` profile key and contract | `make up` with streaming enabled; smoke test registers a schema, produces and consumes a message; other profiles render unchanged |
| 2. Bronze (pattern A) | Stream spec and schema, runner, job chart, one demo stream fed by `lakehouse-events`, [maintenance](maintenance.md) running, checks S1–S4, S7, S12 | Smoke test: produce → row in `iceberg.bronze` visible in Trino within 30 seconds (p95); killing the TaskManager loses and duplicates nothing; bad record lands in the DLQ |
| 3. Silver (pattern B) | New catalog level, silver SQL for the demo stream, dbt gold on top | One writer per table verified; upgrade from a savepoint succeeds |
| 4. Cloud and operations | Kafka backends for managed services (MSK, Event Hubs Kafka API: both unverified), S3/ADLS checkpoints, metrics and alerts on checkpoint failures and consumer lag | Deployed to a real account, not only rendered |
| Later | CDC with Debezium, upsert tables, selective streaming gold | Separate design notes |

On the 12 GB local VM, run streaming with Airbyte, Airflow and Superset scaled down, except when testing the maintenance DAG.

## Open questions

- Which real event source comes first? Testing uses the synthetic one.
- Confirm Apicurio with Avro before phase 1.

## References

[Iceberg Flink writes](https://iceberg.apache.org/docs/latest/flink-writes/) · [Iceberg Flink maintenance](https://iceberg.apache.org/docs/latest/flink-maintenance/) · [Flink operator job management](https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-main/docs/custom-resource/job-management) · [Polaris with Flink](https://polaris.apache.org/guides/flink/) · [Flink operator 1.16.0 announcement](https://flink.apache.org/2026/09/15/apache-flink-kubernetes-operator-1.16.0-release-announcement/)

The numeric starting points (checkpoint interval, retention) are engineering judgment, not measurements from this platform.
