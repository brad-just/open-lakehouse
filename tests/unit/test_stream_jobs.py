import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

import pytest

from lakehouse.checks.base import RepoContext
from lakehouse.checks.streams import StreamCheck
from lakehouse.models.stream import StreamSpec
from lakehouse.streaming.avro import AvroEventSource, Decoder, columns
from lakehouse.streaming.deploy import manifest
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
    assert all("valueFrom" in item for item in env if "CREDENTIAL" in item["name"] or "KEY" in item["name"])
    assert "PythonEnvUtils" in resource["spec"]["logConfiguration"]["log4j-console.properties"]


def test_two_streams_cannot_write_one_table(tmp_path: Path) -> None:
    for name in ("purchases_demo", "copy"):
        shutil.copytree(DEMO, tmp_path / "streaming" / name)
    spec = tmp_path / "streaming/copy/stream.yaml"
    spec.write_text(spec.read_text().replace("name: purchases_demo", "name: copy"))
    findings = StreamCheck().run(RepoContext(tmp_path))
    assert len(findings) == 1 and "already written" in findings[0].message
