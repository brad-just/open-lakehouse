"""Minimal Trino client over the HTTP protocol (stdlib only)."""
import time

from . import config
from .http import basic, env, request


def _headers() -> dict:
    """The ONE place Trino authentication is decided (see docs/authentication.md)."""
    h = {"X-Trino-User": config.TRINO_USER, "X-Trino-Catalog": config.TRINO_CATALOG, "X-Trino-Source": "airflow"}
    if env("TRINO_JWT"):
        h["Authorization"] = f"Bearer {env('TRINO_JWT')}"
    elif env("TRINO_PASSWORD"):
        h["Authorization"] = basic(config.TRINO_USER, env("TRINO_PASSWORD"))
    return h


def run(sql: str, timeout_s: int = 1800) -> list:
    """Execute one statement, wait for completion, return all rows."""
    deadline = time.time() + timeout_s
    resp = request("POST", f"{config.TRINO_URL}/v1/statement", sql.encode(), _headers())
    rows = []
    while True:
        if "error" in resp:
            e = resp["error"]
            raise RuntimeError(f"trino: {e.get('errorName')}: {e.get('message')}\n--- statement ---\n{sql[:2000]}")
        rows.extend(resp.get("data", []))
        nxt = resp.get("nextUri")
        if not nxt:
            return rows
        if time.time() > deadline:
            raise TimeoutError("trino statement timed out")
        time.sleep(0.2)
        resp = request("GET", nxt, None, _headers())
