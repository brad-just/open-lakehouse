from typing import Any

import pytest
from pydantic import SecretStr

from lakehouse.polaris.client import HttpResponse, PolarisError, PolarisTransport
from lakehouse.polaris.initializer import CatalogInitializer, grants_for
from lakehouse.polaris.models import AccessLevel, InitSettings, PrincipalCredentials, StorageSpec

ENV = {
    "ROOT_CLIENT_ID": "root",
    "ROOT_CLIENT_SECRET": "rs",
    "STORAGE_BASE_LOCATION": "s3://lakehouse/warehouse",
    "STORAGE_ENDPOINT": "http://s3:8333",
    "STORAGE_PATH_STYLE": "true",
    "STORAGE_STS_UNAVAILABLE": "true",
    **{f"PRINCIPAL_{lvl.name}_CLIENT_{k}": f"{lvl.value}-{k.lower()}" for lvl in AccessLevel for k in ("ID", "SECRET")},
}


class FakePolaris(PolarisTransport):
    """Remembers what exists so repeated creates answer 409, like the real server."""

    def __init__(self, fail_tokens: int = 0) -> None:
        self.calls: list[tuple[str, str, Any]] = []
        self._seen: set[tuple[str, str]] = set()
        self._fail_tokens = fail_tokens

    def send(
        self,
        method: str,
        url: str,
        *,
        headers: dict[str, str] | None = None,
        json: Any = None,
        form: dict[str, str] | None = None,
    ) -> HttpResponse:
        if url.endswith("/oauth/tokens"):
            if self._fail_tokens > 0:
                self._fail_tokens -= 1
                return HttpResponse(401)
            return HttpResponse(200, {"access_token": "t"})
        self.calls.append((method, url.split("//", 1)[1].split("/", 1)[1], json))
        # Like the real server, refuse a grant on a namespace that has not been created.
        if url.endswith("/grants") and json["grant"].get("namespace"):
            created = {c[2]["namespace"][0] for c in self.calls if c[0] == "POST" and c[1].endswith("/namespaces")}
            if json["grant"]["namespace"][0] not in created:
                return HttpResponse(404)
        key = (method, url)
        if method == "POST" and key in self._seen and not url.endswith("/reset"):
            return HttpResponse(409)
        if method == "POST":
            self._seen.add(key)
        return HttpResponse(201 if method == "POST" else 200)


def settings() -> InitSettings:
    return InitSettings.from_env(ENV)


def paths(fake: FakePolaris) -> list[str]:
    return [p for _, p, _ in fake.calls]


def test_settings_read_from_environment() -> None:
    s = settings()
    assert s.catalog_name == "lakehouse"
    assert s.principals[AccessLevel.INGEST].client_id == "ingest-id"
    assert s.storage.path_style_access and s.storage.sts_unavailable


def test_storage_config_omits_unset_options() -> None:
    api = StorageSpec(base_location="s3://b/w", endpoint="http://e", path_style_access=True).to_api()
    assert api == {
        "storageType": "S3",
        "allowedLocations": ["s3://b/w"],
        "endpoint": "http://e",
        "pathStyleAccess": True,
    }


def test_ingest_is_confined_to_one_namespace_and_read_cannot_write() -> None:
    ingest = grants_for(AccessLevel.INGEST, ["bronze"])
    assert ingest and all(g.namespace == ("bronze",) for g in ingest)
    read = {g.privilege for g in grants_for(AccessLevel.READ)}
    assert "TABLE_READ_DATA" in read and not {p for p in read if "WRITE" in p or "CREATE" in p or "DROP" in p}
    assert [g.privilege for g in grants_for(AccessLevel.ADMIN)] == ["CATALOG_MANAGE_CONTENT"]


def test_stream_writes_bronze_and_silver_but_drops_nothing() -> None:
    fake = FakePolaris()
    CatalogInitializer(settings(), fake, sleep=lambda _: None).run()
    granted = [b["grant"] for _, path, b in fake.calls if "/catalog-roles/stream/grants" in path]
    assert {tuple(g["namespace"]) for g in granted if g["privilege"] == "TABLE_WRITE_DATA"} == {
        ("bronze",),
        ("silver",),
    }
    assert {g["type"] for g in granted} == {"namespace"}
    assert not {g["privilege"] for g in granted if "DROP" in g["privilege"]}


def test_run_creates_catalog_levels_credentials_and_namespaces() -> None:
    fake = FakePolaris()
    CatalogInitializer(settings(), fake, sleep=lambda _: None).run()
    p = paths(fake)
    assert "api/management/v1/catalogs" in p
    assert sum(x.endswith("/reset") for x in p) == len(AccessLevel)
    created_namespaces = [b["namespace"] for _, path, b in fake.calls if path.endswith("/namespaces")]
    assert created_namespaces == [["bronze"], ["silver"], ["gold"]]
    reset = next(b for _, path, b in fake.calls if path.endswith("lakehouse-ingest/reset"))
    assert reset == {"clientId": "ingest-id", "clientSecret": "ingest-secret"}


def test_run_twice_is_idempotent() -> None:
    fake = FakePolaris()
    initializer = CatalogInitializer(settings(), fake, sleep=lambda _: None)
    initializer.run()
    initializer.run()  # 409 on every create must not raise


def test_waits_for_polaris_then_gives_up() -> None:
    slept: list[float] = []
    CatalogInitializer(settings(), FakePolaris(fail_tokens=2), sleep=slept.append).run()
    assert slept == [5, 5]
    with pytest.raises(PolarisError, match="not ready"):
        CatalogInitializer(
            settings().model_copy(update={"wait_seconds": 10}), FakePolaris(fail_tokens=99), sleep=lambda _: None
        ).run()


def test_credentials_hide_the_secret_in_repr() -> None:
    assert "hunter2" not in repr(PrincipalCredentials(client_id="a", client_secret=SecretStr("hunter2")))
