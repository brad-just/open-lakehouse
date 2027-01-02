"""Streaming checks: the platform (profile setting ``streaming.backend``) and one running stream."""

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


@pytest.mark.component("trino")
def test_streaming_table_is_marked_for_streaming_maintenance(target, job, sql):
    schema, table = target.spec.sink.table.split(".")
    rows = sql(f'select key, value from iceberg.{schema}."{table}$properties"')
    assert dict(rows).get("lakehouse.maintenance.class") == "streaming", rows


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
    accepted = sent.total - sent.malformed

    wait_for_rows(sql, target, run, accepted)
    # Bronze keeps the source's own duplicates; delivery must add none.
    assert row_counts(sql, target, run) == [accepted, accepted, accepted - sent.duplicate]
    latency = p95_latency_seconds(sql, target, run)
    assert latency <= FRESHNESS_SECONDS, f"p95 from event to commit is {latency:.0f} s"
    # The dead-letter sink is at-least-once, so more than were sent is allowed.
    env.wait_for(
        lambda: streaming.topic_records(dead_letters) - dead_before >= sent.malformed,
        timeout=60,
        what=f"{sent.malformed} dead-letter records",
    )


@pytest.mark.component("trino")
@pytest.mark.flow
@pytest.mark.slow
@pytest.mark.parametrize("component", ["taskmanager", "jobmanager"])
def test_streaming_survives_losing_a_pod(target, job, sql, run_id, component):
    """Every event lands exactly once although a pod of the job is killed while events arrive."""
    run = f"smoke-{run_id}-{component[:2]}"
    with ThreadPoolExecutor(max_workers=1) as background:
        publishing = background.submit(streaming.publish, target, run, count=6000, rate=100)
        wait_for_rows(sql, target, run, 1)
        streaming.kill(target, component)
        sent = publishing.result()
    accepted = sent.total - sent.malformed
    wait_for_rows(sql, target, run, accepted, timeout=600)
    assert row_counts(sql, target, run) == [accepted, accepted, accepted - sent.duplicate]


def row_counts(sql, target, run) -> list[int]:
    """Rows, distinct Kafka positions and distinct events of one producer run."""
    position = "(_kafka_topic, _kafka_partition, _kafka_offset)"
    query = (
        f"select count(*), count(distinct {position}), count(distinct event_id) from iceberg.{target.spec.sink.table}"
    )
    return list(sql(f"{query} where run_id = '{run}'")[0])


def wait_for_rows(sql, target, run, expected, timeout=120) -> None:
    env.wait_for(lambda: row_counts(sql, target, run)[0] >= expected, timeout=timeout, what=f"{expected} rows of {run}")


def p95_latency_seconds(sql, target, run) -> float:
    """95th percentile from creating an event to the commit that made it queryable.

    An event is created just before it is sent, so this is slightly more than the time since it reached Kafka.
    """
    schema, table = target.spec.sink.table.split(".")
    query = f"""
        with files as (
          select e.data_file.file_path as path, min(s.committed_at) as committed
          from iceberg.{schema}."{table}$all_entries" e
          join iceberg.{schema}."{table}$snapshots" s on s.snapshot_id = e.snapshot_id
          where e.status = 1 group by 1)
        select approx_percentile(to_milliseconds(f.committed - t.event_time), 0.95) / 1000.0
        from iceberg.{target.spec.sink.table} t join files f on f.path = t."$path" where t.run_id = '{run}'"""
    return float(sql(query)[0][0])
