# Next steps: testing and debugging

_Updated 2026-12-30._

## Start here
Paused 2026-12-30 with the cluster stopped. Phase 1 and table maintenance are on `feat/streaming-flink` ([PR 5](https://github.com/brad-just/open-lakehouse/pull/5)). After [resuming](#resume-the-local-environment), in order:

1. **Make hourly maintenance fit next to a stream.** Its Spark executor stayed `Pending` (93% of memory requested, with Airbyte, Airflow and Superset at 0). Options: run small modes on the driver alone, shrink the requests on `local`, or give the VM more memory. Then rerun it while `make stream-send` is publishing, and check that the file count drops and no rows change.
2. **Check that the platform fits with streaming on**: about 2 GB was free with everything but Superset running. If Airbyte syncs no longer fit, turn `streaming.backend` off in `local` by default.
3. **Check the `maintenance_weekly` run** started on 2026-12-30 (it only lists orphan files).
4. **Finish the cleanup**: the two failed `pipeline-faker-demo-airbyte-sync-*` pods in `airflow`; the six finished `bench-*` SparkApplications in `lakehouse-bench` (results are in `bench/results/`); tables `smoke_e7c9ea62.t` and `smoke_8da3dab7.t` with their schemas; `s3://lakehouse/flink/spike/`. The empty namespaces `flink-spike-operator`, `minio` and `nessie` must be deleted by a person.
5. **Merge the PR, then point Airflow back at `main`.** The local release follows the feature branch, because `main` has no maintenance DAGs yet. After the merge, `make up COMPONENT=airflow` switches it back. Running `make up` *before* the merge also switches it, which removes the maintenance DAGs; keep them with `helmfile -e local --state-values-set dags.branch=feat/streaming-flink apply`.
6. **[Phase 2](streaming.md#roadmap)**: the job chart (state kept across upgrades, HA, one Kafka user per job, catalog level `ingest`), schema registration at deploy, and checks S1–S4, S7, S12.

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
8. **Stream processing**: phase 1 done; see [streaming.md](streaming.md). Gaps: TLS on the broker, registry authentication, per-job Kafka users.
9. **Table maintenance**: on ([maintenance.md](maintenance.md)). Open: the hourly run beside a stream, orphan deletion, alerts.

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
