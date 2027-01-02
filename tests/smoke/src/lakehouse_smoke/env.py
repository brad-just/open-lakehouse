"""Profile/registry discovery, Kubernetes access and port-forward management for the smoke suite."""

from __future__ import annotations

import base64
import os
import socket
import subprocess
import time
from collections.abc import Callable
from contextlib import AbstractContextManager, nullcontext
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from kubernetes import client, config

from lakehouse.models import Component, Profile, Registry

REPO = Path(__file__).resolve().parents[4]
PROFILE = os.environ.get("SMOKE_PROFILE", "local")
# local: reach services through `kubectl port-forward`; incluster: use <svc>.<ns>.svc.cluster.local directly.
MODE = os.environ.get("SMOKE_MODE", "local")


@lru_cache
def registry() -> dict[str, Component]:
    """The component registry, by component name."""
    return Registry.from_file(REPO / "components/registry.yaml").components


@lru_cache
def profile() -> Profile:
    """The profile under test (``SMOKE_PROFILE``)."""
    return Profile.from_file(REPO / f"profiles/{PROFILE}/profile.yaml")


def enabled(component: str) -> bool:
    """Whether a component is deployed: enabled (profile override beats registry) and its required backends selected."""
    comp = registry().get(component)
    if comp is None or (comp.requires and not comp.requires.met_by(profile().backends)):
        return False
    override = (profile().components or {}).get(component, {})
    return bool(override.get("enabled", comp.enabled))


def namespace(component: str) -> str:
    """Namespace a component is deployed to."""
    return registry()[component].namespace


@dataclass(frozen=True)
class KubeClients:
    """The Kubernetes API clients the suite uses."""

    core: client.CoreV1Api
    apps: client.AppsV1Api
    custom: client.CustomObjectsApi
    batch: client.BatchV1Api


@lru_cache
def _kube() -> KubeClients:
    try:
        config.load_incluster_config()
    except config.ConfigException:
        config.load_kube_config()
    return KubeClients(client.CoreV1Api(), client.AppsV1Api(), client.CustomObjectsApi(), client.BatchV1Api())


def core() -> client.CoreV1Api:
    """Core API client."""
    return _kube().core


def apps() -> client.AppsV1Api:
    """Apps API client."""
    return _kube().apps


def custom() -> client.CustomObjectsApi:
    """Custom objects API client (SparkApplications)."""
    return _kube().custom


def secret(ns: str, name: str) -> dict[str, str]:
    """Read a Secret with its values decoded.

    Args:
        ns: Namespace.
        name: Secret name.

    Returns:
        Key to decoded value.
    """
    s = core().read_namespaced_secret(name, ns)
    return {k: base64.b64decode(v).decode() for k, v in (s.data or {}).items()}


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port: int = s.getsockname()[1]
        return port


class PortForwardManager:
    """Keeps one ``kubectl port-forward`` per Service and restarts it if it dies."""

    def __init__(self) -> None:
        """Create an empty manager."""
        self._forwards: dict[tuple[str, str, int], tuple[subprocess.Popen[bytes], int]] = {}

    def endpoint(self, ns: str, svc: str, port: int) -> tuple[str, int]:
        """Address at which a Service is reachable from where the suite runs.

        Args:
            ns: Service namespace.
            svc: Service name.
            port: Service port.

        Returns:
            ``(host, port)``: the in-cluster DNS name in ``incluster`` mode, else a local forwarded port.

        Raises:
            RuntimeError: If a port-forward exits or never becomes reachable.
        """
        if MODE == "incluster":
            return f"{svc}.{ns}.svc.cluster.local", port
        key = (ns, svc, port)
        if key in self._forwards and self._forwards[key][0].poll() is not None:
            del self._forwards[key]  # kubectl port-forward dies when its pod connection resets
        if key not in self._forwards:
            self._forwards[key] = self._start(ns, svc, port)
        return "127.0.0.1", self._forwards[key][1]

    @staticmethod
    def _start(ns: str, svc: str, port: int) -> tuple[subprocess.Popen[bytes], int]:
        local = _free_port()
        proc = subprocess.Popen(
            ["kubectl", "-n", ns, "port-forward", f"svc/{svc}", f"{local}:{port}"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        for _ in range(100):
            if proc.poll() is not None:
                raise RuntimeError(f"port-forward to {ns}/{svc}:{port} exited")
            with socket.socket() as s:
                if s.connect_ex(("127.0.0.1", local)) == 0:
                    return proc, local
            time.sleep(0.1)
        proc.terminate()
        raise RuntimeError(f"port-forward to {ns}/{svc}:{port} never became reachable")

    def close(self) -> None:
        """Terminate every forward."""
        for proc, _ in self._forwards.values():
            proc.terminate()
        self._forwards.clear()


_manager = PortForwardManager()


def endpoint(ns: str, svc: str, port: int) -> tuple[str, int]:
    """``(host, port)`` at which a Service is reachable (see ``PortForwardManager.endpoint``)."""
    return _manager.endpoint(ns, svc, port)


def url(ns: str, svc: str, port: int, scheme: str = "http") -> str:
    """URL at which a Service is reachable."""
    h, p = endpoint(ns, svc, port)
    return f"{scheme}://{h}:{p}"


def close_forwards() -> None:
    """Terminate all port-forwards (called at the end of the session)."""
    _manager.close()


def wait_for[T](fn: Callable[[], T], timeout: float | None = None, interval: float = 3, what: str = "condition") -> T:
    """Retry ``fn`` until it returns a truthy value without raising.

    Args:
        fn: Probe to call repeatedly.
        timeout: Seconds to keep trying; defaults to ``SMOKE_WAIT`` (180).
        interval: Seconds between attempts.
        what: Description used in the failure message.

    Returns:
        The first truthy value ``fn`` returns.

    Raises:
        AssertionError: If the deadline passes first.
    """
    deadline = time.time() + (timeout if timeout is not None else float(os.environ.get("SMOKE_WAIT", 180)))
    last: object = None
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


def noop() -> AbstractContextManager[None]:
    """A context manager that does nothing."""
    return nullcontext()


_UNITS = {"Ki": 1 / 1024, "Mi": 1.0, "Gi": 1024.0}


def _mib(q: str) -> float:
    for u, factor in _UNITS.items():
        if q.endswith(u):
            return float(q[:-2]) * factor
    return float(q) / 1024 / 1024


def free_memory_mib() -> float:
    """Allocatable node memory minus the memory requests of all scheduled pods (what is still schedulable)."""
    alloc = sum(_mib(n.status.allocatable["memory"]) for n in core().list_node().items)
    used = 0.0
    for p in core().list_pod_for_all_namespaces(field_selector="status.phase!=Succeeded,status.phase!=Failed").items:
        if not p.spec.node_name:
            continue
        reqs = [_mib((c.resources.requests or {}).get("memory", "0")) for c in p.spec.containers]
        init = [_mib((c.resources.requests or {}).get("memory", "0")) for c in (p.spec.init_containers or [])]
        used += max(sum(reqs), max(init, default=0))
    return alloc - used
