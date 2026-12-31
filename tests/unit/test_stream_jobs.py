import json
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import requests
from pydantic import ValidationError

from lakehouse.checks.base import RepoContext
from lakehouse.checks.streams import StreamCheck, StreamStateCheck
from lakehouse.checks.versions import VersionCheck
from lakehouse.maintenance.spark_job import RETENTION
from lakehouse.models.yamlio import read_yaml
from lakehouse.streaming.avro import AvroEventSource, Decoder, columns
from lakehouse.streaming.client_pod import client_pod
from lakehouse.streaming.connection import SECRET_ENV, KafkaConnection
from lakehouse.streaming.generator import GeneratorSettings, RecordKind, SyntheticPurchaseSource
from lakehouse.streaming.prepare import StreamPreparer

ROOT = Path(__file__).resolve().parents[2]
DEMO = ROOT / "streaming/purchases_demo"
SCHEMA = json.loads((DEMO / "schema.avsc").read_text(encoding="utf-8"))
NOW = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def test_demo_schema_matches_the_synthetic_events() -> None:
    source = SyntheticPurchaseSource(GeneratorSettings(run_id="r", malformed_rate=0.2), lambda: NOW)
    encoded = AvroEventSource(source, SCHEMA, 7).records()
    decoder = Decoder(lambda schema_id: SCHEMA)
    seen = set()
    for _, record in zip(range(50), encoded, strict=False):
        seen.add(record.kind)
        if record.kind is RecordKind.MALFORMED:
            with pytest.raises(ValueError):
                decoder.decode(record.value)
            continue
        row = decoder.decode(record.value)
        assert list(row) == [name for name, _ in columns(SCHEMA)]
        assert row["event_time"] == int(NOW.timestamp() * 1000)
    assert {RecordKind.VALID, RecordKind.MALFORMED} <= seen


def test_two_streams_cannot_write_one_table(tmp_path: Path) -> None:
    for name in ("purchases_demo", "copy"):
        shutil.copytree(DEMO, tmp_path / "streaming" / name)
    spec = tmp_path / "streaming/copy/stream.yaml"
    spec.write_text(spec.read_text().replace("name: purchases_demo", "name: copy"))
    findings = StreamCheck().run(RepoContext(tmp_path))
    assert len(findings) == 1 and "already written" in findings[0].message


def test_streams_on_one_topic_share_its_schema(tmp_path: Path) -> None:
    for name in ("purchases_demo", "copy"):
        shutil.copytree(DEMO, tmp_path / "streaming" / name)
    spec = tmp_path / "streaming/copy/stream.yaml"
    spec.write_text(
        spec.read_text().replace("name: purchases_demo", "name: copy").replace("table: bronze.p", "table: bronze.q")
    )
    schema = tmp_path / "streaming/copy/schema.avsc"
    schema.write_text(schema.read_text().replace('"quantity"', '"amount"'))
    findings = StreamCheck().run(RepoContext(tmp_path))
    assert len(findings) == 1 and "declares another schema" in findings[0].message


def test_bronze_keeps_its_lineage_columns(tmp_path: Path) -> None:
    shutil.copytree(DEMO, tmp_path / "streaming/purchases_demo")
    model = tmp_path / "streaming/purchases_demo/bronze.sql"
    model.write_text(model.read_text().replace("  _kafka_topic,\n", "  -- _kafka_topic\n"))
    findings = StreamCheck().run(RepoContext(tmp_path))
    assert len(findings) == 1 and findings[0].message.endswith("must select _kafka_topic")


def test_profile_runs_only_streams_that_exist(tmp_path: Path) -> None:
    profile = tmp_path / "profiles/x/profile.yaml"
    profile.parent.mkdir(parents=True)
    profile.write_text((ROOT / "profiles/local/profile.yaml").read_text().replace("jobs: []", "jobs: [nope]"))
    findings = StreamCheck().run(RepoContext(tmp_path))
    assert len(findings) == 1 and "streaming/nope" in findings[0].message


def test_job_state_stays_outside_the_warehouse(tmp_path: Path) -> None:
    shutil.copytree(ROOT / "backends", tmp_path / "backends")
    assert StreamStateCheck().run(RepoContext(tmp_path)) == []
    values = tmp_path / "backends/storage/s3/stream-jobs.yaml.gotmpl"
    values.write_text(values.read_text().replace("/flink", "/warehouse/flink"))
    assert len(StreamStateCheck().run(RepoContext(tmp_path))) == 1


@pytest.mark.parametrize(
    "field",
    [
        {"name": "x", "type": "bytes"},
        {"name": "x", "type": {"type": "long", "logicalType": "timestamp-micros"}},
        {"name": "_x", "type": "long"},
        {"name": "x", "type": "long", "defualt": 0},
        {"name": "EVENT_ID", "type": "string"},
    ],
)
def test_unusable_schema_is_refused(field: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        columns({**SCHEMA, "fields": [*SCHEMA["fields"], field]})


def test_records_from_before_a_field_existed_get_its_default() -> None:
    source = SyntheticPurchaseSource(GeneratorSettings(run_id="r"), lambda: NOW)
    record = next(AvroEventSource(source, SCHEMA, 1).records())
    newer = {**SCHEMA, "fields": [{"name": "channel", "type": ["null", "string"], "default": None}, *SCHEMA["fields"]]}
    row = Decoder(lambda _: SCHEMA, newer).decode(record.value)
    assert row["channel"] is None and row["run_id"] == "r"


class _Recorder:
    """Stands in for the broker and the registry."""

    def __init__(self, refuse: bool = False) -> None:
        self.calls: list[str] = []
        self._refuse = refuse

    def create(self, topic: str) -> bool:
        self.calls.append(topic)
        return True

    def register(self, subject: str, schema: dict[str, Any]) -> int:
        if self._refuse:
            raise requests.HTTPError("409")
        self.calls.append(subject)
        return 1


def test_prepare_registers_the_schema_before_creating_topics() -> None:
    target = _Recorder()
    StreamPreparer(target, target).prepare(DEMO)
    assert target.calls == ["events.purchases-value", "events.purchases", "events.purchases.dlq"]
    refusing = _Recorder(refuse=True)
    with pytest.raises(requests.HTTPError):
        StreamPreparer(refusing, refusing).prepare(DEMO)
    assert refusing.calls == []


def test_kafka_outlives_snapshots_on_streaming_tables() -> None:
    """Rule S10: after an outage a job replays from Kafka what its table does not have yet."""
    kafka = read_yaml(ROOT / "charts/kafka/values.yaml")
    assert timedelta(hours=kafka["retentionHours"]) > RETENTION["streaming"] >= timedelta(hours=24)


def test_client_pod_reads_the_whole_streaming_contract() -> None:
    env = client_pod("p", ["-V"])["spec"]["containers"][0]["env"]
    assert {e["name"]: e["valueFrom"]["secretKeyRef"]["key"] for e in env} == SECRET_ENV


def test_connection_authenticates_only_with_credentials() -> None:
    plain = KafkaConnection.from_env({}, bootstrap_servers="b:9092")
    assert plain.client_config() == {"bootstrap.servers": "b:9092", "security.protocol": "PLAINTEXT"}
    login = {"KAFKA_SASL_MECHANISM": "SCRAM-SHA-512", "KAFKA_USERNAME": "u", "KAFKA_PASSWORD": "s3cret"}
    secured = KafkaConnection.from_env({"KAFKA_BOOTSTRAP_SERVERS": "b:9092", **login})
    assert secured.client_config()["sasl.password"] == "s3cret"
    assert 'username="u" password="s3cret";' in secured.flink_options()["properties.sasl.jaas.config"]
    assert "s3cret" not in repr(secured)


def test_stream_cannot_write_an_airbyte_table(tmp_path: Path) -> None:
    shutil.copytree(DEMO, tmp_path / "streaming/purchases_demo")
    shutil.copytree(ROOT / "pipelines", tmp_path / "pipelines")
    spec = tmp_path / "streaming/purchases_demo/stream.yaml"
    spec.write_text(spec.read_text().replace("bronze.purchases_demo", "bronze.faker_demo_users"))
    findings = StreamCheck().run(RepoContext(tmp_path))
    assert len(findings) == 1 and "belongs to pipeline faker_demo" in findings[0].message


@pytest.mark.parametrize(
    ("file", "old", "new"),
    [
        ("docker/flink/Dockerfile", "flink:2.3.1-", "flink:2.4.0-"),
        ("docker/spark/Dockerfile", "ICEBERG_VERSION=1.12.0", "ICEBERG_VERSION=1.13.0"),
        ("components/registry.yaml", 'version: "1.16.1"', 'version: "1.17.0"'),
    ],
)
def test_coupled_versions_must_move_together(tmp_path: Path, file: str, old: str, new: str) -> None:
    for name in ("docker/flink/Dockerfile", "docker/flink/pyproject.toml", "docker/spark/Dockerfile"):
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ROOT / name, tmp_path / name)
    for name in ("components", "charts/stream-jobs"):
        shutil.copytree(ROOT / name, tmp_path / name)
    assert VersionCheck().run(RepoContext(tmp_path)) == []
    path = tmp_path / file
    text = path.read_text(encoding="utf-8")
    assert old in text
    path.write_text(text.replace(old, new), encoding="utf-8")
    assert VersionCheck().run(RepoContext(tmp_path))
