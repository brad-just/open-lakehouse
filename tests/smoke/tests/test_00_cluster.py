"""L0: cluster-level health. Fast, no component specifics."""

from lakehouse_smoke import env

BAD_WAITING = {
    "CrashLoopBackOff",
    "ImagePullBackOff",
    "ErrImagePull",
    "CreateContainerConfigError",
    "RunContainerError",
}


def test_nodes_ready():
    nodes = env.core().list_node().items
    assert nodes, "no nodes"
    for n in nodes:
        ready = next(c.status for c in n.status.conditions if c.type == "Ready")
        assert ready == "True", f"node {n.metadata.name} not Ready"


def test_enabled_component_pods_healthy():
    problems = []
    for name in sorted(c for c in env.registry() if env.enabled(c)):
        ns = env.namespace(name)
        for p in env.core().list_namespaced_pod(ns).items:
            if p.status.phase in ("Succeeded",):
                continue
            if p.status.phase == "Failed":
                if p.metadata.owner_references and any(o.kind == "Job" for o in p.metadata.owner_references):
                    continue  # finished/retried Job pods (e.g. Airbyte discover) are not an outage
                problems.append(f"{ns}/{p.metadata.name}: Failed")
                continue
            for cs in p.status.container_statuses or []:
                w = cs.state.waiting
                if w and w.reason in BAD_WAITING:
                    problems.append(f"{ns}/{p.metadata.name}/{cs.name}: {w.reason}")
                elif not cs.ready and p.status.phase == "Running":
                    problems.append(f"{ns}/{p.metadata.name}/{cs.name}: not ready")
    assert not problems, "\n".join(problems)
