"""Streaming checks: the platform (profile setting ``streaming.backend``) and one running stream."""

import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from lakehouse_smoke import env, streaming

FRESHNESS_SECONDS = 30  # docs/streaming.md, latency target
ROUND_TRIP = Path(streaming.__file__).with_name("roundtrip.py")


@pytest.mark.component("kafka")
@pytest.mark.component("schema-registry")
@pytest.mark.flow
def test_streaming_platform_round_trip(run_id):
    """A client with only Secret lakehouse-streaming registers a schema, produces and consumes; bad ones are refused."""
    code = ROUND_TRIP.read_text(encoding="utf-8")
    assert "round trip ok" in streaming.run_client(f"smoke-roundtrip-{run_id}", ["-c", code, run_id])


@pytest.fixture(scope="module")
def target() -> streaming.StreamingTarget:
    return streaming.StreamingTarget.from_env()


@pytest.fixture(scope="module")
def job(target):
    if not env.enabled("flink-operator"):
        pytest.skip(f"streaming is off in profile '{env.PROFILE}'")
    found = streaming.deployment(target)
    if found is None:
        pytest.skip(f"stream not deployed: run `make stream-up NAME={target.spec.name}`")
    return found


def test_streaming_job_is_running(target, job):
    def running() -> bool:
        status = streaming.deployment(target).get("status", {})
        return status.get("jobStatus", {}).get("state") == "RUNNING"

    env.wait_for(running, what=f"Flink job {target.spec.job_name} to be RUNNING")


def test_streaming_job_reads_kafka_once(target, job):
    """Bronze, silver and dead letters share one source (docs/streaming.md, pattern B)."""
    (source,) = streaming.sources(target)
    assert source.count("KafkaSource") == 1, source


@pytest.fixture(scope="module")
def silver(target, job) -> str:
    if target.spec.silver is None:
        pytest.skip(f"stream {target.spec.name} has no silver table")
    return target.spec.silver.table


@pytest.mark.component("trino")
def test_streaming_tables_are_marked_for_streaming_maintenance(target, job, sql):
    for name in target.spec.tables:
        schema, table = name.split(".")
        rows = sql(f'select key, value from iceberg.{schema}."{table}$properties"')
        assert dict(rows).get("lakehouse.maintenance.class") == "streaming", (name, rows)


@pytest.mark.component("trino")
@pytest.mark.flow
@pytest.mark.slow
def test_streaming_events_reach_iceberg_once_and_bad_ones_the_dlq(target, job, sql, run_id):
    """Synthetic source -> Kafka -> Flink -> Iceberg, with undecodable records going to the dead-letter topic."""
    run = f"smoke-{run_id}"
    dead_letters = target.spec.source.dead_letter_topic
    dead_before = streaming.topic_records(dead_letters)
    sent = streaming.publish(target, run, count=1000, rate=200)
    assert sent.malformed and sent.duplicate, f"the run exercised no bad or repeated records: {sent}"

    assert_delivered(sql, target, run, [sent])
    for table in target.spec.tables:
        latency = p95_latency_seconds(sql, table, run)
        print(f"{table}: p95 from event to commit {latency:.1f} s")
        assert latency <= FRESHNESS_SECONDS, f"{table}: p95 from event to commit is {latency:.0f} s"
    # The dead-letter sink is at-least-once, so more than were sent is allowed.
    env.wait_for(
        lambda: streaming.topic_records(dead_letters) - dead_before >= sent.malformed,
        timeout=60,
        what=f"{sent.malformed} dead-letter records",
    )


@pytest.mark.component("trino")
@pytest.mark.flow
@pytest.mark.slow
def test_streaming_silver_drops_repeats_also_after_an_upgrade(target, silver, sql, run_id):
    """What was seen before a savepoint is still known after it; bronze keeps every delivery."""
    run = f"smoke-{run_id}-sp"
    sent = [streaming.publish(target, run, count=300, rate=100)]
    assert_delivered(sql, target, run, sent)
    sent.append(streaming.publish(target, run, count=300, rate=100))
    assert_delivered(sql, target, run, sent)

    restored_from = streaming.upgrade_from_savepoint(target)
    assert "/savepoints/" in restored_from, restored_from
    sent.append(streaming.publish(target, run, count=300, rate=100))
    assert_delivered(sql, target, run, sent, timeout=300)


@pytest.mark.component("trino")
@pytest.mark.flow
@pytest.mark.slow
@pytest.mark.parametrize("component", ["taskmanager", "jobmanager"])
def test_streaming_survives_losing_a_pod(target, job, sql, run_id, component):
    """Every event lands exactly once although a pod of the job is killed while events arrive."""
    run = f"smoke-{run_id}-{component[:2]}"
    with ThreadPoolExecutor(max_workers=1) as background:
        publishing = background.submit(streaming.publish, target, run, count=6000, rate=100)
        env.wait_for(lambda: bronze_counts(sql, target, run)[0], timeout=120, what=f"first rows of {run}")
        streaming.kill(target, component)
        sent = publishing.result()
    assert_delivered(sql, target, run, [sent], timeout=600)
    print({table: f"p95 {p95_latency_seconds(sql, table, run):.0f} s" for table in target.spec.tables})


def bronze_counts(sql, target, run) -> list[int]:
    """Rows, distinct Kafka positions and distinct events of one producer run."""
    position = "(_kafka_topic, _kafka_partition, _kafka_offset)"
    query = (
        f"select count(*), count(distinct {position}), count(distinct event_id) from iceberg.{target.spec.sink.table}"
    )
    return list(sql(f"{query} where run_id = '{run}'")[0])


def silver_counts(sql, table, run) -> list[int]:
    """Rows and distinct events of one producer run."""
    return list(sql(f"select count(*), count(distinct event_id) from iceberg.{table} where run_id = '{run}'")[0])


def assert_delivered(sql, target, run, sent, timeout=120) -> None:
    """Bronze has every readable record once. Silver has every event once, however often it was published.

    Args:
        sql: Runs a statement.
        target: Stream under test.
        run: Producer run.
        sent: What each publication of the run reported.
        timeout: Seconds to wait for the rows.
    """
    delivered = sum(part.total - part.malformed for part in sent)
    events = sent[0].total - sent[0].malformed - sent[0].duplicate
    table = target.spec.silver.table if target.spec.silver else None

    def arrived() -> bool:
        return bronze_counts(sql, target, run)[0] >= delivered and (
            table is None or silver_counts(sql, table, run)[0] >= events
        )

    env.wait_for(arrived, timeout=timeout, what=f"{delivered} deliveries and {events} events of {run}")
    # A wrong extra row would come with a later commit than the last expected one.
    time.sleep(2 * target.spec.checkpoint_seconds)
    assert bronze_counts(sql, target, run) == [delivered, delivered, events]
    if table and target.spec.silver.deduplicate:
        assert silver_counts(sql, table, run) == [events, events]


def p95_latency_seconds(sql, name, run) -> float:
    """95th percentile from creating an event to the commit that made it queryable.

    An event is created just before it is sent, so this is slightly more than the time since it reached Kafka.
    """
    schema, table = name.split(".")
    query = f"""
        with files as (
          select e.data_file.file_path as path, min(s.committed_at) as committed
          from iceberg.{schema}."{table}$all_entries" e
          join iceberg.{schema}."{table}$snapshots" s on s.snapshot_id = e.snapshot_id
          where e.status = 1 group by 1)
        select approx_percentile(to_milliseconds(f.committed - t.event_time), 0.95) / 1000.0
        from iceberg.{name} t join files f on f.path = t."$path" where t.run_id = '{run}'"""
    return float(sql(query)[0][0])
