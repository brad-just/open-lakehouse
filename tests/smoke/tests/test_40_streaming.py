"""Streaming checks: the platform (profile setting ``streaming.backend``) and one stream (``make stream-up``)."""

from pathlib import Path

import pytest
from lakehouse_smoke import env, streaming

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

    def counts() -> list[int]:
        query = f"select count(*), count(distinct event_id) from iceberg.{target.spec.sink.table}"
        return sql(f"{query} where run_id = '{run}'")[0]

    env.wait_for(lambda: counts()[0] >= accepted, timeout=120, what=f"{accepted} rows from {run}")
    # Bronze keeps the source's own duplicates; delivery must add none.
    assert counts() == [accepted, accepted - sent.duplicate]
    # The dead-letter sink is at-least-once, so more than were sent is allowed.
    env.wait_for(
        lambda: streaming.topic_records(dead_letters) - dead_before >= sent.malformed,
        timeout=60,
        what=f"{sent.malformed} dead-letter records",
    )
