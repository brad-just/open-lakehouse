"""Profile/registry discovery, Kubernetes access and port-forward management for the smoke suite."""
from __future__ import annotations

import base64
import os
import socket
import subprocess
import time
from contextlib import contextmanager
from functools import lru_cache
from pathlib import Path

import yaml
from kubernetes import client, config

REPO = Path(__file__).resolve().parents[4]
PROFILE = os.environ.get("SMOKE_PROFILE", "local")
# local: reach services through `kubectl port-forward`; incluster: use <svc>.<ns>.svc.cluster.local directly.
MODE = os.environ.get("SMOKE_MODE", "local")


def _yaml(path: Path) -> dict:
    return yaml.safe_load(path.read_text()) or {}


@lru_cache
def registry() -> dict:
    return _yaml(REPO / "components/registry.yaml")["components"]


@lru_cache
def profile() -> dict:
    return _yaml(REPO / f"profiles/{PROFILE}/profile.yaml")


def enabled(component: str) -> bool:
    reg = registry().get(component, {})
    over = (profile().get("components") or {}).get(component, {})
    return bool(over.get("enabled", reg.get("enabled", False)))


def namespace(component: str) -> str:
    return registry()[component]["namespace"]


@lru_cache
def _kube():
    try:
        config.load_incluster_config()
    except config.ConfigException:
        config.load_kube_config()
    return client.CoreV1Api(), client.AppsV1Api(), client.CustomObjectsApi(), client.BatchV1Api()


def core():
    return _kube()[0]


def apps():
    return _kube()[1]


def custom():
    return _kube()[2]


def secret(ns: str, name: str) -> dict[str, str]:
    s = core().read_namespaced_secret(name, ns)
    return {k: base64.b64decode(v).decode() for k, v in (s.data or {}).items()}


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


_forwards: dict[tuple, tuple[subprocess.Popen, int]] = {}


def endpoint(ns: str, svc: str, port: int) -> tuple[str, int]:
    """(host, port) at which a Service is reachable from where the suite runs."""
    if MODE == "incluster":
        return f"{svc}.{ns}.svc.cluster.local", port
    key = (ns, svc, port)
    if key not in _forwards:
        local = _free_port()
        proc = subprocess.Popen(
            ["kubectl", "-n", ns, "port-forward", f"svc/{svc}", f"{local}:{port}"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        for _ in range(100):
            if proc.poll() is not None:
                raise RuntimeError(f"port-forward to {ns}/{svc}:{port} exited")
            with socket.socket() as s:
                if s.connect_ex(("127.0.0.1", local)) == 0:
                    break
            time.sleep(0.1)
        else:
            proc.terminate()
            raise RuntimeError(f"port-forward to {ns}/{svc}:{port} never became reachable")
        _forwards[key] = (proc, local)
    return "127.0.0.1", _forwards[key][1]


def url(ns: str, svc: str, port: int, scheme: str = "http") -> str:
    h, p = endpoint(ns, svc, port)
    return f"{scheme}://{h}:{p}"


def close_forwards() -> None:
    for proc, _ in _forwards.values():
        proc.terminate()
    _forwards.clear()


def wait_for(fn, timeout: float = 120, interval: float = 3, what: str = "condition"):
    """Retry `fn` until it returns a truthy value or raises nothing; return its value. Raises AssertionError on timeout."""
    deadline = time.time() + float(os.environ.get("SMOKE_WAIT", timeout))
    last = None
    while time.time() < deadline:
        try:
            r = fn()
            if r:
                return r
            last = "falsy result"
        except Exception as e:  # noqa: BLE001 - retried until the deadline
            last = e
        time.sleep(interval)
    raise AssertionError(f"timed out waiting for {what}: {last}")


@contextmanager
def noop():
    yield
