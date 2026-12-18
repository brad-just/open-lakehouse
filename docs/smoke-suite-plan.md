# Startup smoke-test suite (design notes; implemented in tests/smoke, run with `make smoke`)

**Goal:** one command that, after `make up`, proves every enabled component is up and that the cross-component paths work, with a pass/fail/skip report that is readable by humans, CI and agents.

## Decision: Python + uv (agreed)
Python fits (Trino, Kubernetes, Postgres, S3 and Airflow clients all exist; the bench runner is already Python) and `uv` removes the old-interpreter problem (this Mac's default `python3` is 3.6). One caveat: **run it in two modes**, because in-cluster DNS differs from a laptop:
- **in-cluster Job** (default for CI and cloud): container image, talks to `*.svc.cluster.local`, no port-forwards.
- **local mode** (`uv run`): fixtures start and stop `kubectl port-forward` for each service.

## Layout
```
tests/smoke/
  pyproject.toml, uv.lock          # python >= 3.11, pinned deps
  src/lakehouse_smoke/
    cli.py                         # `uv run lakehouse-smoke --profile local --wait 600`
    profile.py                     # reads registry + profiles/<env> to know what is enabled
    registry.py                    # @check(component=..., layer=..., needs=[...]) decorator
    clients.py                     # kube, trino, s3, psql, http helpers (credentials read from K8s Secrets, never printed)
    checks/ {cluster,contracts,postgres,storage,nessie,trino,spark,airflow,superset,airbyte,observability}.py
  docker/Dockerfile                # for the in-cluster Job
```
New component = add `checks/<name>.py` (the `add-component` skill gets a step for this); a check for a disabled component is **skipped**, never failed.

## Layers (each layer runs only if the previous one passed)
- **L0 Cluster:** nodes Ready, expected releases deployed, all pods Ready/Completed, no CrashLoop/ImagePull, PVCs bound.
- **L1 Contracts:** per consumer `<component>-db` has all keys and logs in to Postgres; `lakehouse-storage` exists (seaweedfs); cloud profiles: ExternalSecrets `Ready`, ClusterSecretStore valid.
- **L2 Component health:** Postgres databases exist; S3 put/get/delete on the bucket; Nessie `/q/health` and Iceberg REST config; Trino `/v1/info` not starting, worker count; Spark operator webhook + controller; Airflow `/api/v2/monitor/health`; Superset `/health` + login; Airbyte `/api/v1/health` + temporal DBs.
- **L3 Flows:** (a) Trino CTAS/INSERT/SELECT on Iceberg (also asserts the data files appear in the bucket); (b) Spark SQL: a tiny SparkApplication writes and Trino reads it back; (c) Airflow: trigger a built-in test DAG, KubernetesExecutor task pod runs; (d) Superset registers Trino and runs a query via SQL Lab API; (e) Airbyte Faker → Postgres sync (when enabled).
- **L4 Optional perf canary:** TPC-H SF 0.01 Q1 and Q6 under a time budget (catches gross regressions, not benchmarks).

## Behaviour
- `--wait N`: retry with backoff up to N seconds per check (components start in dependency order, so early failures are normal).
- Output: table to terminal, `results.json`, JUnit XML; exit 0 only if nothing failed (skips are listed).
- Each failure prints the next diagnostic command (reuses the troubleshoot skill's ladder).
- Tests create uniquely named schemas/tables/buckets prefixes and clean up in finalizers, so reruns are safe.
- Regression checks for bugs already hit: Nessie REST path, Trino heap vs memory limit, Airbyte `CREATEDB`, Airflow hook deadlock, Airbyte storage not calling real AWS (assert no outbound S3 requests to `amazonaws.com` via config check), SeaweedFS auth.

## Wiring
`make smoke` (and `make up` at the end) runs local mode; `make smoke-job` applies the in-cluster Job; CI `e2e-kind` job calls it; the `deploy` skill's last step is `make smoke`. `scripts/smoke.sh` is deleted once parity is reached.

## Build order
1. Skeleton, profile discovery, L0 + L1 + Trino flow (replaces today's script). 2. L2 for every component. 3. L3 Spark and Superset→Trino. 4. Airflow DAG + Airbyte sync (blocked on the Airbyte storage decision). 5. Container image + Job + CI. 6. Cloud-profile checks (ExternalSecrets, workload identity) once an Azure or AWS environment exists.

## Open questions
- Is a ~2-minute in-cluster Job acceptable on every `make up`, or opt-in with `SMOKE=1`?
- Keep the perf canary (L4) in the default run?
- JUnit/JSON only, or also publish to a Superset dashboard later?
