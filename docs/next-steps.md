# Next steps: testing and debugging

_Updated 2026-12-30._

## Start here
The maintenance job, streaming design, demo stream (run on the local cluster 2026-12-30) and guide are on `feat/streaming-flink`.

1. Review and merge the streaming PR. After the merge, preview maintenance with `--plan` before unpausing its DAGs.
2. Confirm Apicurio with Avro, then start [roadmap phase 1](streaming.md#roadmap).
3. Leftovers of the phase 0 spike in the local cluster: its Kafka, registry and operator are still installed (the demo reuses the operator). To remove them:
   ```bash
   kubectl -n lakehouse-bench delete deploy,svc spike-kafka spike-registry
   ```
   ```bash
   helm uninstall flink-operator -n flink-spike-operator
   ```
   ```bash
   kubectl delete namespace flink-spike-operator
   ```
   Also drop `iceberg.flink_spike.purchases` and its schema in Trino, if present.

## Where things stand

| Area | State |
|---|---|
| `local` profile on kind | Polaris catalog deployed. Smoke tests pass in groups; `pipeline_faker_demo` passes; all 8 benchmark runs complete with no failed queries |
| Catalog data | Recreated, not migrated. The old `nessie_db`, its role, orphaned warehouse files and stale images were removed; an empty `nessie` namespace remains |
| CI | `validate`, `secrets-scan`, `hadolint` and the `e2e` kind job pass on PR #4 |
| Azure / AWS profiles and Terraform | Render and `terraform validate` only. Never applied |
| Branch protection on `main` | On: PR required, checks `validate`, `secrets-scan`, `hadolint` |

## Resume the local environment
```bash
colima start lakehouse --cpu 4 --memory 12   # profile created for this project (your `default` profile is untouched)
docker start lakehouse-control-plane         # kind node; pods recover on their own (Postgres and Polaris first)
kubectl config use-context kind-lakehouse
make smoke
```
This VM cannot run everything at once: scale idle components to 0 before benchmarks or heavy flows.
If the node will not come back: `make quickstart` (data is lost; re-run the Trino benchmarks to reload tables).

## Open items
0. **Polaris follow-ups**: push the `polaris-init` image to a registry and override `image` for cloud profiles (they cannot deploy without it); verify the S3/ADLS catalog storage settings; re-run the benchmarks with the same components scaled down on both catalogs if a like-for-like comparison is wanted.
1. **Cloud profiles**: `terraform plan`/apply in a scratch Azure and AWS account, then deploy. Expect chart-key fixes (ADLS auth in Trino/Polaris/Spark, Airbyte on Azure/S3 storage types, Airflow remote logging). Cloud smoke checks (ExternalSecrets, workload identity) are not written yet.
2. **Smoke suite**: add an in-cluster Job mode (`SMOKE_MODE=incluster` is wired in `env.py` but there is no image or Job manifest), a Spark headroom skip like the Airbyte one, and observability checks once that component is enabled somewhere.
3. **Airflow DAG delivery**: replace the per-file ConfigMap mounts with git-sync.
4. **Polaris**: wire an external IdP (OIDC) for catalog authentication, and review snapshot/GC behaviour before relying on time travel (`expire_snapshots` from Spark deletes files on `local`; cloud storage untested).
5. **Airbyte sizing**: sync pods request ~4 GiB regardless of `JOB_MAIN_CONTAINER_*`; find the supported way to shrink the orchestrator/connector requests.
6. **Hardening**: default `admin/admin` for Superset and Airflow, NetworkPolicies, ingress + TLS, per-component DB roles, pin Redis image by digest.
7. **Scale**: benchmarks at SF10+ on a multi-node cluster; Trino worker scale-out curves.
8. **Stream processing**: design proposed in [streaming.md](streaming.md). Phase 0 spike and the demo stream pass on `local`; next is phase 1. Performance accepted; options for slow recovery are in the spike results.
9. **Table maintenance for all tables**: built ([maintenance.md](maintenance.md)). After merge: preview with `--plan`, then unpause the `maintenance_*` DAGs. Spark compaction and snapshot expiry through Polaris work on `local` (2026-12-28); orphan file removal and maintenance alongside a live writer are untested.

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
