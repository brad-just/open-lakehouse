from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from lakehouse.maintenance.launcher import LauncherSettings, MaintenanceError, MaintenanceLauncher
from lakehouse.maintenance.spark_job import Maintainer, Options, Policy, Table, parse_args

NOW = datetime(2026, 1, 10, tzinfo=UTC)
REPO = Path(__file__).resolve().parents[2]


def plan(mode: str, **properties: str) -> list[str]:
    table = Table(("bronze",), "t", {k.replace("__", "."): v for k, v in properties.items()})
    return [step.name for step in Policy(Options(mode)).plan(table, NOW)]


def test_batch_tables_are_maintained_daily_and_streaming_tables_hourly() -> None:
    streaming = {"lakehouse__maintenance__class": "streaming"}
    full = ["set_properties", "compact", "expire_snapshots"]
    assert plan("daily") == full and plan("hourly") == []
    assert plan("hourly", **streaming) == full and plan("daily", **streaming) == []
    assert plan("weekly") == plan("weekly", **streaming) == ["remove_orphan_files"]


def test_a_table_can_opt_out_and_gc_disabled_tables_keep_their_files() -> None:
    assert plan("daily", lakehouse__maintenance__enabled="false") == []
    disabled = {"gc.enabled": "false"}
    table = Table(("a",), "t", disabled)
    assert [s.name for s in Policy(Options("daily")).plan(table, NOW)] == ["set_properties", "compact"]
    assert Policy(Options("weekly")).plan(table, NOW) == []


def test_unknown_class_is_an_error() -> None:
    with pytest.raises(ValueError, match="class"):
        plan("daily", lakehouse__maintenance__class="fast")


@pytest.mark.parametrize(
    ("properties", "cutoff"),
    [
        ({}, "2026-01-03"),
        ({"history.expire.max-snapshot-age-ms": str(int(timedelta(days=9).total_seconds() * 1000))}, "2026-01-01"),
    ],
)
def test_expiry_keeps_the_retention_period(properties: dict[str, str], cutoff: str) -> None:
    step = Policy(Options("daily")).plan(Table(("a",), "t", properties), NOW)[-1]
    assert f"TIMESTAMP '{cutoff} 00:00:00" in step.sql and "retain_last => 1" in step.sql


def test_orphans_are_only_listed_unless_asked() -> None:
    table = Table(("a",), "t", {})
    assert "dry_run => true" in Policy(Options("weekly")).plan(table, NOW)[0].sql
    assert "dry_run => false" in Policy(Options("weekly", delete_orphans=True)).plan(table, NOW)[0].sql


class FakeEngine:
    def __init__(self) -> None:
        self.ran: list[str] = []

    def rows(self, sql: str) -> list[Any]:
        if sql.startswith("SHOW NAMESPACES IN lakehouse.`a`.`b`"):
            return []
        if sql.startswith("SHOW NAMESPACES IN lakehouse.`a`"):
            return [("a.b",)]
        if sql.startswith("SHOW NAMESPACES"):
            return [("a",)]
        if sql.startswith("SHOW TABLES"):
            return [("ns", "bad"), ("ns", "good")]
        if sql.startswith("SHOW TBLPROPERTIES"):
            if "`bad`" in sql:
                raise RuntimeError("broken table")
            return []
        self.ran.append(sql)
        return []


def test_every_table_is_found_and_one_failure_does_not_stop_the_rest() -> None:
    engine = FakeEngine()
    maintainer = Maintainer(engine, Policy(Options("daily")))
    assert list(maintainer.namespaces()) == [("a",), ("a", "b")]
    failures = maintainer.run([], NOW)
    assert [f.split(":")[0] for f in failures] == ["a.bad", "a.b.bad"]
    assert sum("rewrite_data_files" in sql for sql in engine.ran) == 2


def test_plan_only_runs_nothing() -> None:
    engine = FakeEngine()
    Maintainer(engine, Policy(Options("daily"))).run(["a"], NOW, plan_only=True)
    assert engine.ran == []


def test_retention_override_needs_a_namespace() -> None:
    with pytest.raises(SystemExit):
        parse_args(["--mode", "daily", "--retention-seconds", "0"])


class FakeApi:
    def __init__(self, state: str) -> None:
        self.state, self.deleted = state, False

    def create_namespaced_custom_object(self, *args: object) -> None:
        pass

    def get_namespaced_custom_object(self, *args: object) -> dict[str, Any]:
        return {"status": {"applicationState": {"state": self.state}}}

    def delete_namespaced_custom_object(self, *args: object) -> None:
        self.deleted = True


@pytest.mark.parametrize("state", ["COMPLETED", "FAILED"])
def test_launcher_reports_and_cleans_up(state: str) -> None:
    api = FakeApi(state)
    launcher = MaintenanceLauncher(
        api, lambda pod, ns: "noise\nMAINTENANCE INFO ok", LauncherSettings(), REPO, sleep=lambda _: None
    )
    if state == "COMPLETED":
        assert launcher.run("daily") == "MAINTENANCE INFO ok"
    else:
        with pytest.raises(MaintenanceError, match="FAILED"):
            launcher.run("daily")
    assert api.deleted


def test_manifest_uses_the_backend_settings() -> None:
    launcher = MaintenanceLauncher(FakeApi(""), lambda p, n: "", LauncherSettings(), REPO)
    spec = launcher.manifest("m", ["--mode", "daily"])["spec"]
    assert "spark.sql.catalog.lakehouse.s3.endpoint" in spec["sparkConf"]
    assert "AWS_ACCESS_KEY_ID" in spec["driver"]["envSecretKeyRefs"]


def test_zero_executors_runs_in_the_driver() -> None:
    settings = LauncherSettings.from_env({"MAINTENANCE_EXECUTORS": "0"})
    spec = MaintenanceLauncher(FakeApi(""), lambda p, n: "", settings, REPO).manifest("m", ["--mode", "hourly"])["spec"]
    assert spec["arguments"] == ["--mode", "hourly", "--driver-only"] and spec["executor"]["instances"] == 1
    assert parse_args(spec["arguments"]).driver_only


def test_s3_settings_get_the_profile_region() -> None:
    settings = LauncherSettings.from_env({"STORAGE_BACKEND": "s3", "STORAGE_REGION": "eu-west-1"})
    spec = MaintenanceLauncher(FakeApi(""), lambda p, n: "", settings, REPO).manifest("m", [])["spec"]
    assert spec["sparkConf"]["spark.sql.catalog.lakehouse.client.region"] == "eu-west-1"
    assert not [value for value in spec["sparkConf"].values() if "${" in value]
    for pod in ("driver", "executor"):
        assert {"name": "AWS_REGION", "value": "eu-west-1"} in spec[pod]["env"]
