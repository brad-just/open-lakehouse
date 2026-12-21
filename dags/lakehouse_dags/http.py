import os

import requests


def request(method: str, url: str, body=None, headers=None, timeout: int = 60):
    """JSON request helper; returns the decoded body ({} when empty) and raises RuntimeError with the server's message."""
    r = requests.request(method, url, json=body, headers=headers, timeout=timeout)
    if not r.ok:
        raise RuntimeError(f"{method} {url} -> HTTP {r.status_code}: {r.text[:500]}")
    return r.json() if r.content else {}


def env(name: str):
    return os.environ.get(name) or None
