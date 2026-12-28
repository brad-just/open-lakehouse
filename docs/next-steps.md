# Next steps: testing and debugging

_Updated 2026-12-18 after the second bring-up session._

## Where things stand

| Area | State |
|---|---|
| `local` profile on kind (SeaweedFS, CloudNativePG, Polaris, Trino, Spark operator, Airbyte, Airflow, Superset) | Deployed; `make smoke` passes 24 checks (1 skipped: observability is disabled) on a **12 GB** Colima VM |
| Airbyte | Works locally: `minio` storage type pointed at SeaweedFS plus a no-op stub image. Faker to Postgres sync verified, logs/state land in the object store |
| Superset | `trino` driver added to the image; Trino registered and queried through SQL Lab |
| Airflow | `lakehouse_smoke` DAG (shipped as a ConfigMap) runs on the KubernetesExecutor |
| Benchmarks | Trino: TPC-H, TPC-DS SF1, ClickBench, Iceberg write, concurrency all pass. Spark: TPC-H, TPC-DS SF1, ClickBench all pass (see [benchmarks.md](benchmarks.md)) |
| Azure / AWS profiles and Terraform | Render and `terraform validate` only. Never applied |
| Branch protection on `main` | On: PR required, checks `validate`, `secrets-scan`, `hadolint` |

## Resume the local environment
```bash
colima start lakehouse --cpu 4 --memory 12   # profile created for this project (your `default` profile is untouched)
docker start lakehouse-control-plane         # kind node; pods recover on their own (Postgres and Polaris first)
kubectl config use-context kind-lakehouse
make smoke
```
If the node will not come back: `make quickstart` (data is lost; re-run the Trino benchmarks to reload tables).

## Open items
1. **Cloud profiles**: `terraform plan`/apply in a scratch Azure and AWS account, then deploy. Expect chart-key fixes (ADLS auth in Trino/Polaris/Spark, Airbyte on Azure/S3 storage types, Airflow remote logging). Cloud smoke checks (ExternalSecrets, workload identity) are not written yet.
2. **Smoke suite**: add an in-cluster Job mode (`SMOKE_MODE=incluster` is wired in `env.py` but there is no image or Job manifest), a Spark headroom skip like the Airbyte one, and observability checks once that component is enabled somewhere.
3. **Airflow DAG delivery**: replace the per-file ConfigMap mounts with git-sync.
4. **Polaris**: wire an external IdP (OIDC) for catalog authentication, and review snapshot/GC behaviour before relying on time travel or `expire_snapshots`.
5. **Airbyte sizing**: sync pods request ~4 GiB regardless of `JOB_MAIN_CONTAINER_*`; find the supported way to shrink the orchestrator/connector requests.
6. **Hardening**: default `admin/admin` for Superset and Airflow, NetworkPolicies, ingress + TLS, per-component DB roles, pin Redis image by digest.
7. **Scale**: benchmarks at SF10+ on a multi-node cluster; Trino worker scale-out curves.

## Debugging cheat-sheet

| Symptom | Look at |
|---|---|
| Release fails on `helmfile apply` | `helm -n <ns> list -a`; failed atomic installs roll back, so reproduce with `helmfile -e <p> -l component=<c> template` first |
| `no matches for kind` CRD errors | Use `--skip-diff-on-install` on first install (the Makefile does) |
| Pod pending / OOMKilled / API server timeouts | `kubectl describe pod`; check VM memory (`docker exec lakehouse-control-plane free -m`); Trino heap must stay under the container limit |
| Missing DB/storage secret | `kubectl -n <ns> get secret <component>-db lakehouse-storage`; then `kubectl -n lakehouse-system get cluster,database` |
| ImagePull errors | `docker manifest inspect <image>`, then `make load-images` for locally built images |
| Trino cannot reach the catalog | `make logs COMPONENT=polaris`; the REST path is `/api/catalog` on port 8181 (token at `/api/catalog/v1/oauth/tokens`) |
| Spark job fails or hangs | `kubectl -n lakehouse-bench get sparkapplication`; a Pending executor means no memory; jobs only run in namespaces listed under `spark.jobNamespaces` |
| Airflow install hangs | Helm hooks + `--wait` deadlock: jobs must have `useHelmHooks: false` (already set) |
| Airbyte sync pod Pending | Sync pods request ~4 GiB; scale Trino/Superset down or use a bigger VM |
| Any smoke failure | `make smoke SMOKE_ARGS='-k <name> -x'`; each test names the component it covers |
