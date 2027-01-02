import io
import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from itertools import islice

import pytest
from pydantic import ValidationError

from lakehouse.streaming.cli import parse_settings
from lakehouse.streaming.events import PurchaseEvent
from lakehouse.streaming.generator import GeneratorSettings, Record, RecordKind, SyntheticPurchaseSource
from lakehouse.streaming.publisher import Publisher
from lakehouse.streaming.sinks import DeliveryError, KafkaSink, LineSink

NOW = datetime(2026, 1, 1, tzinfo=UTC)


def take(count: int, **settings: float) -> list[Record]:
    source = SyntheticPurchaseSource(GeneratorSettings.model_validate({"run_id": "r", **settings}), lambda: NOW)
    return list(islice(source.records(), count))


def test_same_seed_same_records() -> None:
    assert take(50, seed=7) == take(50, seed=7)
    assert take(50, seed=7) != take(50, seed=8)


def test_valid_events_match_the_contract_and_have_no_gaps() -> None:
    records = take(500, duplicate_rate=0.2, late_rate=0.2, malformed_rate=0.2)
    assert {r.kind for r in records} == set(RecordKind)
    events = {
        e.event_id: e
        for e in (PurchaseEvent.model_validate_json(r.value) for r in records if r.kind is not RecordKind.MALFORMED)
    }
    assert sorted(e.sequence for e in events.values()) == list(range(len(events)))
    for record in records:
        if record.kind is RecordKind.MALFORMED:
            with pytest.raises(ValidationError):
                PurchaseEvent.model_validate_json(record.value)
        elif record.kind is RecordKind.LATE:
            assert PurchaseEvent.model_validate_json(record.value).event_time <= NOW - timedelta(seconds=1)


def test_duplicates_repeat_an_earlier_record_exactly() -> None:
    seen: set[bytes] = set()
    for record in take(200, duplicate_rate=0.3):
        assert (record.value in seen) == (record.kind is RecordKind.DUPLICATE)
        seen.add(record.value)


def test_rates_cannot_exceed_one() -> None:
    with pytest.raises(ValidationError):
        GeneratorSettings(run_id="r", duplicate_rate=0.6, late_rate=0.6)


def test_publisher_paces_and_counts() -> None:
    out = io.StringIO()
    waits: list[float] = []
    source = SyntheticPurchaseSource(GeneratorSettings(run_id="r"), lambda: NOW)
    summary = Publisher(source, LineSink(out), lambda: 0.0, waits.append).run(count=3, rate=2)
    assert summary.total == 3 and summary.by_kind == {RecordKind.VALID: 3}
    assert waits == [0.5, 1.0]
    assert [json.loads(line)["sequence"] for line in out.getvalue().splitlines()] == [0, 1, 2]


class FailingProducer:
    def produce(self, topic: str, value: bytes, key: str, on_delivery: Callable[..., None]) -> None:
        on_delivery("broker down", None)

    def poll(self, timeout: float) -> int:
        return 0

    def flush(self, timeout: float) -> int:
        return 0


def test_kafka_sink_reports_failed_deliveries() -> None:
    sink = KafkaSink(FailingProducer(), "t")
    sink.send(take(1)[0])
    with pytest.raises(DeliveryError, match="broker down"):
        sink.close()


class FullQueueProducer:
    """Has room for one message until it is polled with a timeout; optionally every message then fails."""

    def __init__(self, error: str | None = None) -> None:
        self.sent: list[bytes] = []
        self._error = error
        self._queued: list[Callable[..., None]] = []

    def produce(self, topic: str, value: bytes, key: str, on_delivery: Callable[..., None]) -> None:
        if self._queued:
            raise BufferError("Local: Queue full")
        self._queued.append(on_delivery)
        self.sent.append(value)

    def poll(self, timeout: float) -> int:
        if timeout:
            for callback in self._queued:
                callback(self._error, None)
            if self._error is None:
                self._queued.clear()
        return 0

    def flush(self, timeout: float) -> int:
        return 0


def test_kafka_sink_waits_for_room_in_the_queue() -> None:
    producer = FullQueueProducer()
    sink = KafkaSink(producer, "t")
    records = take(3)
    for record in records:
        sink.send(record)
    sink.close()
    assert producer.sent == [record.value for record in records]


def test_kafka_sink_gives_up_when_a_full_queue_does_not_drain() -> None:
    sink = KafkaSink(FullQueueProducer("timed out"), "t")
    first, second = take(2)
    sink.send(first)
    with pytest.raises(DeliveryError, match="timed out"):
        sink.send(second)


def test_cli_defaults_to_stdout(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)
    settings = parse_settings(["--count", "5"])
    assert settings.bootstrap_servers is None and settings.topic == "events.purchases"
