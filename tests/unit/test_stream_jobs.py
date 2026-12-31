import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

import pytest

from lakehouse.checks.base import RepoContext
from lakehouse.checks.streams import StreamCheck
from lakehouse.checks.versions import VersionCheck
from lakehouse.models.stream import StreamSpec
from lakehouse.streaming.avro import AvroEventSource, Decoder, columns
from lakehouse.streaming.connection import SECRET_ENV, KafkaConnection
from lakehouse.streaming.deploy import client_pod, manifest
from lakehouse.streaming.generator import GeneratorSettings, RecordKind, SyntheticPurchaseSource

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


def test_manifest_takes_credentials_only_from_secrets() -> None:
    resource = manifest(StreamSpec.from_file(DEMO / "stream.yaml"))
    assert resource["metadata"]["name"] == "purchases-demo"
    env = resource["spec"]["podTemplate"]["spec"]["containers"][0]["env"]
    assert all(
        "valueFrom" in item for item in env if any(word in item["name"] for word in ("CREDENTIAL", "KEY", "PASSWORD"))
    )
    assert "PythonEnvUtils" in resource["spec"]["logConfiguration"]["log4j-console.properties"]


def test_two_streams_cannot_write_one_table(tmp_path: Path) -> None:
    for name in ("purchases_demo", "copy"):
        shutil.copytree(DEMO, tmp_path / "streaming" / name)
    spec = tmp_path / "streaming/copy/stream.yaml"
    spec.write_text(spec.read_text().replace("name: purchases_demo", "name: copy"))
    findings = StreamCheck().run(RepoContext(tmp_path))
    assert len(findings) == 1 and "already written" in findings[0].message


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
    for name in ("components", "src/lakehouse/streaming"):
        shutil.copytree(ROOT / name, tmp_path / name)
    assert VersionCheck().run(RepoContext(tmp_path)) == []
    path = tmp_path / file
    text = path.read_text(encoding="utf-8")
    assert old in text
    path.write_text(text.replace(old, new), encoding="utf-8")
    assert VersionCheck().run(RepoContext(tmp_path))
