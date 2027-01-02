import json
import re
import shutil
import subprocess
import sys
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
from lakehouse.models.avro import columns
from lakehouse.models.stream import StreamSpec
from lakehouse.models.yamlio import read_yaml
from lakehouse.streaming.avro import AvroEventSource, Decoder, UndecodableRecordError
from lakehouse.streaming.client_pod import IMAGE, client_pod
from lakehouse.streaming.connection import SECRET_ENV, KafkaConnection
from lakehouse.streaming.generator import GeneratorSettings, RecordKind, SyntheticPurchaseSource
from lakehouse.streaming.prepare import KafkaNotReadyError, StreamPreparer
from lakehouse.streaming.registry_client import SchemaRegistry

ROOT = Path(__file__).resolve().parents[2]
DEMO = ROOT / "streaming/purchases_demo"
SCHEMA = json.loads((DEMO / "schema.avsc").read_text(encoding="utf-8"))
NOW = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


def _streams(root: Path, *names: str) -> list[Path]:
    """Copies of the demo, and the dbt project it needs. Each but the first writes tables and models of its own."""
    shutil.copytree(ROOT / "dbt", root / "dbt", ignore=shutil.ignore_patterns("target", "logs"))
    for name in names:
        shutil.copytree(DEMO, root / "streaming" / name)
        spec = root / "streaming" / name / "stream.yaml"
        if name != DEMO.name:
            text = spec.read_text(encoding="utf-8").replace("\ndbt:\n  schedule", "\nunused:\n  schedule")
            spec.write_text(re.sub(r"\nunused:\n.*\n", "\n", text).replace("purchases_demo", name), encoding="utf-8")
    return [root / "streaming" / name for name in names]


def _problems(root: Path) -> list[str]:
    return [finding.message for finding in StreamCheck().run(RepoContext(root))]


def _edit(path: Path, old: str, new: str) -> None:
    text = path.read_text(encoding="utf-8")
    assert old in text
    path.write_text(text.replace(old, new), encoding="utf-8")


def test_demo_schema_matches_the_synthetic_events() -> None:
    source = SyntheticPurchaseSource(GeneratorSettings(run_id="r", malformed_rate=0.2), lambda: NOW)
    encoded = AvroEventSource(source, SCHEMA, 7).records()
    decoder = Decoder(lambda schema_id: SCHEMA)
    seen = set()
    for _, record in zip(range(50), encoded, strict=False):
        seen.add(record.kind)
        if record.kind is RecordKind.MALFORMED:
            with pytest.raises(UndecodableRecordError):
                decoder.decode(record.value)
            continue
        row = decoder.decode(record.value)
        assert list(row) == [name for name, _ in columns(SCHEMA)]
        assert row["event_time"] == int(NOW.timestamp() * 1000)
    assert {RecordKind.VALID, RecordKind.MALFORMED} <= seen


@pytest.mark.parametrize("table", ["bronze.purchases_demo", "silver.purchases_demo"])
def test_two_streams_cannot_write_one_table(tmp_path: Path, table: str) -> None:
    _, copy = _streams(tmp_path, DEMO.name, "copy")
    assert _problems(tmp_path) == []
    _edit(copy / "stream.yaml", f"{table.split('.')[0]}.copy", table)
    assert _problems(tmp_path)[0].endswith(f"{table} is already written by stream copy")


@pytest.mark.parametrize(
    ("file", "sql"),
    [
        ("faker_demo/silver/purchases_demo.sql", "select 1 as x"),
        ("faker_demo/silver/other.sql", "{{ config(alias='purchases_demo') }} select 1 as x"),
        ("faker_demo/gold/other.sql", "{{ config(\n  schema='silver', alias=\"Purchases_Demo\") }} select 1 as x"),
        ("unconfigured/purchases_demo.sql", "select 1 as x"),
        ("faker_demo/gold/purchases_demo.sql", "{{ config(schema='bronze') }} select 1 as x"),
    ],
)
def test_stream_cannot_write_a_dbt_table(tmp_path: Path, file: str, sql: str) -> None:
    _streams(tmp_path, DEMO.name)
    model = tmp_path / "dbt/models" / file
    model.parent.mkdir(exist_ok=True)
    model.write_text(sql, encoding="utf-8")
    (problem,) = _problems(tmp_path)
    assert problem.endswith(f"is already written by dbt (dbt/models/{file})")


def test_dbt_table_named_in_a_properties_file_is_found(tmp_path: Path) -> None:
    _streams(tmp_path, DEMO.name)
    _edit(
        tmp_path / "dbt/models/faker_demo/schema.yml",
        "- name: users\n",
        "- name: users\n    config: {alias: purchases_demo}\n",
    )
    (problem,) = _problems(tmp_path)
    assert problem.endswith("is already written by dbt (dbt/models/faker_demo/silver/users.sql)")


def test_gold_may_share_a_silver_tables_name(tmp_path: Path) -> None:
    _streams(tmp_path, DEMO.name)
    (tmp_path / "dbt/models/purchases_demo/gold/purchases_demo.sql").write_text("select 1 as x", encoding="utf-8")
    assert _problems(tmp_path) == []


@pytest.mark.parametrize(
    ("file", "old", "new", "expected"),
    [
        ("silver.sql", "FROM deduplicated", "FROM events", "must read deduplicated"),
        ("silver.sql", "FROM deduplicated", "FROM deduplicated d JOIN events e ON TRUE", "not JOIN"),
        ("silver.sql", "FROM deduplicated", "FROM deduplicated d, events e", "must read deduplicated once"),
        ("silver.sql", "  quantity,", "  COUNT(*) AS quantity,", "not COUNT()"),
        ("silver.sql", "  quantity,", "  quantity, EXTRACT(HOUR FROM event_time) AS h,", None),
        ("silver.sql", "WHERE", "-- GROUP BY in a comment is fine\nWHERE 'JOIN' <> '' AND", None),
        ("silver.sql", "WHERE", "GROUP  BY event_id --", "not GROUP BY"),
        ("stream.yaml", "key: [event_id]", "key: [nope]", "nope must be a schema field"),
        ("schema.avsc", '"event_id", "type": "string"', '"event_id", "type": ["null", "string"]', "never null"),
        ("stream.yaml", "window_minutes: 60", "window_minutes: 0", "window_minutes"),
        ("stream.yaml", "table: silver.p", "table: gold.p", "silver/table"),
    ],
)
def test_silver_is_row_level_and_deduplicated_safely(
    tmp_path: Path, file: str, old: str, new: str, expected: str | None
) -> None:
    (stream,) = _streams(tmp_path, DEMO.name)
    _edit(stream / file, old, new)
    found = _problems(tmp_path)
    assert found == [] if expected is None else (len(found) == 1 and expected in found[0]), found


def test_silver_needs_both_its_table_and_its_sql(tmp_path: Path) -> None:
    (stream,) = _streams(tmp_path, DEMO.name)
    (stream / "silver.sql").unlink()
    assert "no silver.sql" in _problems(tmp_path)[0]


def test_bronze_only_stream_is_still_valid(tmp_path: Path) -> None:
    (stream,) = _streams(tmp_path, DEMO.name)
    spec = stream / "stream.yaml"
    text = spec.read_text(encoding="utf-8")
    spec.write_text(text[: text.index("\nsilver:")], encoding="utf-8")
    assert "never run" in _problems(tmp_path)[0]
    (stream / "silver.sql").unlink()
    assert _problems(tmp_path) == []
    assert StreamSpec.from_file(spec).tables == ["bronze.purchases_demo"]


def test_streams_on_one_topic_share_its_schema(tmp_path: Path) -> None:
    _, copy = _streams(tmp_path, DEMO.name, "copy")
    _edit(copy / "schema.avsc", '"quantity"', '"amount"')
    (problem,) = _problems(tmp_path)
    assert "declares another schema" in problem


def test_bronze_keeps_its_lineage_columns(tmp_path: Path) -> None:
    (stream,) = _streams(tmp_path, DEMO.name)
    _edit(stream / "bronze.sql", "  _kafka_topic,\n", "  -- _kafka_topic\n")
    (problem,) = _problems(tmp_path)
    assert problem.endswith("must select _kafka_topic")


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

    def __init__(self, refuse: bool = False, ready_after: int = 0) -> None:
        self.calls: list[str] = []
        self._refuse = refuse
        self._unready = ready_after

    def reachable(self) -> bool:
        self._unready -= 1
        return self._unready < 0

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


def test_prepare_waits_until_kafka_is_ready() -> None:
    now = [0.0]

    def sleep(seconds: float) -> None:
        now[0] += seconds

    target = _Recorder(ready_after=3)
    StreamPreparer(target, target, sleep, lambda: now[0]).wait_for_kafka(timeout=60)
    assert now[0] == 15
    never = _Recorder(ready_after=10**6)
    with pytest.raises(KafkaNotReadyError):
        StreamPreparer(never, never, sleep, lambda: now[0]).wait_for_kafka(timeout=60)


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
    (stream,) = _streams(tmp_path, DEMO.name)
    shutil.copytree(ROOT / "pipelines", tmp_path / "pipelines")
    _edit(stream / "stream.yaml", "bronze.purchases_demo", "bronze.faker_demo_users")
    (problem,) = _problems(tmp_path)
    assert "belongs to pipeline faker_demo" in problem


def test_stream_with_dbt_models_cannot_share_a_pipelines_name(tmp_path: Path) -> None:
    _streams(tmp_path, DEMO.name)
    shutil.copytree(ROOT / "pipelines/faker_demo", tmp_path / "pipelines/purchases_demo")
    assert any("has the same name" in problem for problem in _problems(tmp_path))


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


def _encoded() -> bytes:
    source = SyntheticPurchaseSource(GeneratorSettings(run_id="r"), lambda: NOW)
    return next(AvroEventSource(source, SCHEMA, 1).records()).value


def _registry_answers(monkeypatch: pytest.MonkeyPatch, status: int, body: object = None) -> Decoder:
    response = requests.Response()
    response.status_code = status
    response._content = json.dumps(body).encode()
    monkeypatch.setattr(requests, "get", lambda *args, **kwargs: response)
    return Decoder(SchemaRegistry("http://registry").fetch, SCHEMA)


def test_registry_outage_is_not_a_bad_record(monkeypatch: pytest.MonkeyPatch) -> None:
    """The job must stop and retry, not send valid events to the dead-letter topic."""
    with pytest.raises(requests.HTTPError):
        _registry_answers(monkeypatch, 503).decode(_encoded())

    def refuse(*args: object, **kwargs: object) -> None:
        raise requests.ConnectionError("refused")

    monkeypatch.setattr(requests, "get", refuse)
    with pytest.raises(requests.ConnectionError):
        Decoder(SchemaRegistry("http://registry").fetch, SCHEMA).decode(_encoded())


def test_unknown_schema_and_corrupt_body_are_bad_records(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(UndecodableRecordError):
        _registry_answers(monkeypatch, 404).decode(_encoded())
    with pytest.raises(UndecodableRecordError):
        Decoder(lambda _: SCHEMA, SCHEMA).decode(_encoded()[:12])


@pytest.mark.parametrize("definition", ['syntax = "proto3";', '{"type": "object"}'])
def test_schema_that_is_not_avro_is_a_bad_record(monkeypatch: pytest.MonkeyPatch, definition: str) -> None:
    """Retrying cannot help, so one such event must not stall the stream."""
    with pytest.raises(UndecodableRecordError):
        _registry_answers(monkeypatch, 200, {"schema": definition}).decode(_encoded())


def test_answer_that_is_not_from_the_registry_is_an_outage(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ValidationError):
        _registry_answers(monkeypatch, 200, {"message": "starting"}).decode(_encoded())


def test_repo_checks_need_no_avro_library() -> None:
    """`make validate` runs without the dev dependencies and the `streaming` extra."""
    code = "import sys; sys.modules['fastavro'] = None; import lakehouse.checks"
    subprocess.run([sys.executable, "-c", code], check=True, env={"PYTHONPATH": str(ROOT / "src")})


def test_make_builds_and_loads_the_image_client_pods_use() -> None:
    makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
    loaded = re.search(r"for i in ([^;]+); do kind load", makefile)
    assert loaded is not None
    assert f"-t {IMAGE} " in makefile
    assert IMAGE in {f"open-lakehouse/{name}:dev" for name in loaded[1].split()}
