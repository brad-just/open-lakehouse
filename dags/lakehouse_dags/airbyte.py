"""Minimal Airbyte public-API client: find a connection by name, run a sync, wait for it."""

import time

from . import config
from .http import env, request

_token = None


def _headers() -> dict:
    """The ONE place Airbyte authentication is decided (see docs/authentication.md)."""
    global _token
    if env("AIRBYTE_API_TOKEN"):
        return {"Authorization": f"Bearer {env('AIRBYTE_API_TOKEN')}"}
    if env("AIRBYTE_CLIENT_ID") and env("AIRBYTE_CLIENT_SECRET"):
        if _token is None:
            _token = request(
                "POST",
                f"{config.AIRBYTE_URL}/api/public/v1/applications/token",
                {
                    "client_id": env("AIRBYTE_CLIENT_ID"),
                    "client_secret": env("AIRBYTE_CLIENT_SECRET"),
                    "grant-type": "client_credentials",
                },
            )["access_token"]
        return {"Authorization": f"Bearer {_token}"}
    return {}


def _api(method: str, path: str, body=None):
    return request(method, f"{config.AIRBYTE_URL}/api/public/v1{path}", body, _headers())


def connection_id(name: str) -> str:
    """Connections are registered by Terraform (terraform/ingestion) under the pipeline name."""
    for c in _api("GET", "/connections?limit=500").get("data", []):
        if c["name"] == name and c.get("status") != "deprecated":
            return c["connectionId"]
    raise RuntimeError(f"no Airbyte connection named {name!r}: run `make ingest-apply` (terraform/ingestion)")


def sync(name: str, timeout_s: int = 3600, poll_s: int = 10) -> dict:
    cid = connection_id(name)
    job = _api("POST", "/jobs", {"connectionId": cid, "jobType": "sync"})
    job_id = job["jobId"]
    print(f"airbyte: started job {job_id} for connection {name} ({cid})")
    deadline = time.time() + timeout_s
    try:
        while time.time() < deadline:
            j = _api("GET", f"/jobs/{job_id}")
            if j["status"] == "succeeded":
                print(f"airbyte: job {job_id} succeeded, {j.get('rowsSynced')} rows, {j.get('bytesSynced')} bytes")
                return j
            if j["status"] in ("failed", "cancelled"):
                raise RuntimeError(f"airbyte job {job_id} {j['status']}: {j}")
            time.sleep(poll_s)
        raise TimeoutError(f"airbyte job {job_id} still {j['status']} after {timeout_s}s")
    except BaseException:
        try:  # do not leave an orphaned sync running if the task is killed or times out
            _api("DELETE", f"/jobs/{job_id}")
        except Exception:  # noqa: BLE001
            pass
        raise
