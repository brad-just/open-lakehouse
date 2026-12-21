from typing import Any

import pytest

from lakehouse.airbyte import AirbyteClient, AirbyteError, BearerTokenAuth, NoAuth
from lakehouse.airbyte.auth import ClientCredentialsAuth, authenticator_from_settings
from lakehouse.settings import AirbyteSettings


class FakeTransport:
    """Scripted ``JsonTransport``: returns queued responses and records requests."""

    def __init__(self, responses: list[dict[str, Any]]) -> None:
        self.responses = responses
        self.calls: list[tuple[str, str, Any, dict[str, str] | None]] = []

    def request(self, method: str, url: str, body: Any = None, headers: dict[str, str] | None = None) -> dict[str, Any]:
        self.calls.append((method, url, body, headers))
        return self.responses.pop(0)


def make(responses: list[dict[str, Any]], auth: Any = None) -> tuple[AirbyteClient, FakeTransport]:
    transport = FakeTransport(responses)
    ticks = iter(range(0, 10_000))
    client = AirbyteClient(
        "http://ab", auth or NoAuth(), transport, sleep=lambda _s: None, clock=lambda: float(next(ticks))
    )
    return client, transport


CONNECTIONS = {"data": [{"connectionId": "c1", "name": "p", "status": "active"}]}


def test_sync_succeeds_after_polling() -> None:
    client, t = make(
        [
            CONNECTIONS,
            {"jobId": 7, "status": "pending"},
            {"jobId": 7, "status": "running"},
            {"jobId": 7, "status": "succeeded", "rowsSynced": 5},
        ]
    )
    job = client.sync("p")
    assert job.rows_synced == 5
    assert t.calls[1][2] == {"connectionId": "c1", "jobType": "sync"}


def test_sync_failure_cancels_job_and_raises() -> None:
    client, t = make([CONNECTIONS, {"jobId": 7, "status": "pending"}, {"jobId": 7, "status": "failed"}, {}])
    with pytest.raises(AirbyteError, match="failed"):
        client.sync("p")
    assert t.calls[-1][0] == "DELETE"


def test_missing_connection_has_actionable_error() -> None:
    client, _ = make([{"data": []}])
    with pytest.raises(AirbyteError, match="make ingest-apply"):
        client.connection_id("nope")


def test_auth_headers_are_sent() -> None:
    client, t = make([CONNECTIONS], BearerTokenAuth("tok"))
    client.connection_id("p")
    assert t.calls[0][3] == {"Authorization": "Bearer tok"}


def test_client_credentials_fetch_token_once() -> None:
    t = FakeTransport([{"access_token": "abc"}])
    auth = ClientCredentialsAuth("http://ab", "id", "secret", t)
    assert auth.headers() == auth.headers() == {"Authorization": "Bearer abc"}
    assert len(t.calls) == 1


def test_settings_choose_authenticator() -> None:
    t = FakeTransport([])
    assert isinstance(authenticator_from_settings(AirbyteSettings.from_env({}), t), NoAuth)
    assert isinstance(
        authenticator_from_settings(AirbyteSettings.from_env({"AIRBYTE_API_TOKEN": "x"}), t), BearerTokenAuth
    )
    env = {"AIRBYTE_CLIENT_ID": "i", "AIRBYTE_CLIENT_SECRET": "s"}
    assert isinstance(authenticator_from_settings(AirbyteSettings.from_env(env), t), ClientCredentialsAuth)
