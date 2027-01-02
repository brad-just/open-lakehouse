from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from lakehouse.models import BenchResult, PipelineSpec, Profile, Registry

ROOT = Path(__file__).resolve().parents[2]


def test_example_pipeline_loads() -> None:
    spec = PipelineSpec.from_file(ROOT / "pipelines/faker_demo/pipeline.yaml")
    assert spec.name == "faker_demo"
    assert spec.dbt_select == "tag:faker_demo"


def test_pipeline_rejects_unknown_keys_and_bad_names() -> None:
    base: dict[str, Any] = {"name": "ok_name", "source": {"definition_id": "x" * 36, "config": {}}}
    PipelineSpec.model_validate({**base, "source": {**base["source"], "definition_id": "a" * 8 + "-" * 28}})
    with pytest.raises(ValidationError):
        PipelineSpec.model_validate({**base, "surprise": 1})
    with pytest.raises(ValidationError):
        PipelineSpec.model_validate({**base, "name": "Bad-Name"})


def test_pipeline_dbt_select_override() -> None:
    spec = PipelineSpec.model_validate(
        {"name": "p", "source": {"definition_id": "a" * 8 + "-" * 28, "config": {}}, "dbt": {"select": "+gold_x"}}
    )
    assert spec.dbt_select == "+gold_x"


def test_directory_must_match_pipeline_name(tmp_path: Path) -> None:
    d = tmp_path / "wrong_dir"
    d.mkdir()
    (d / "pipeline.yaml").write_text(f"name: right\nsource: {{definition_id: {'a' * 8 + '-' * 28}, config: {{}}}}\n")
    with pytest.raises(ValueError, match="must equal pipeline name"):
        PipelineSpec.from_file(d / "pipeline.yaml")


def test_real_registry_and_profiles_load() -> None:
    registry = Registry.from_file(ROOT / "components/registry.yaml")
    assert registry.unknown_needs() == []
    assert registry.cycles() == []
    for path in (ROOT / "profiles").glob("*/profile.yaml"):
        Profile.from_file(path)


def test_registry_cycle_detection() -> None:
    comp = {"repo": "r", "chart": "c", "version": "1.0.0", "namespace": "n", "enabled": True}
    reg = Registry.model_validate(
        {
            "repositories": {"r": "https://example.com"},
            "components": {"a": {**comp, "needs": ["b"]}, "b": {**comp, "needs": ["a"]}},
        }
    )
    assert reg.cycles()


def test_bench_result_round_trip() -> None:
    doc = {
        "schema_version": 1,
        "suite": "tpch",
        "engine": "trino",
        "scale_factor": 0.01,
        "started_at": "2026-01-01T00:00:00Z",
        "environment": {"profile": "local", "storage_backend": "seaweedfs", "postgres_backend": "in-cluster"},
        "queries": [{"id": "q01", "runs": [0.1, 0.2]}],
    }
    assert BenchResult.model_validate(doc).queries[0].runs == [0.1, 0.2]


def test_streaming_components_need_a_streaming_backend() -> None:
    kafka = Registry.from_file(ROOT / "components/registry.yaml").components["kafka"]
    base = Profile.from_file(ROOT / "profiles/aws/profile.yaml")
    assert kafka.requires is not None
    assert base.backends["streaming"] == "none" and not kafka.requires.met_by(base.backends)
    assert kafka.requires.met_by({**base.backends, "streaming": "strimzi"})
