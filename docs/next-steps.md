# Next steps: testing and debugging

_Updated 2026-12-31._

## Start here
Table maintenance and streaming phases 1 and 2 are on `feat/streaming-flink` ([PR 5](https://github.com/brad-just/open-lakehouse/pull/5)). In order:

1. **Merge the PR, then point Airflow back at `main`** with `make up COMPONENT=airflow`. Until then the local release follows the feature branch, because `main` has no maintenance DAGs. Running `make up` *before* the merge removes them; keep them with `helmfile -e local --state-values-set dags.branch=feat/streaming-flink apply`.
2. **Delete the empty namespaces** `flink-spike-operator`, `minio` and `nessie` (a person must do this).
3. **Rerun `pipeline_faker_demo`** (`make run-pipeline NAME=faker_demo`, Superset at 0). Its last scheduled run (2027-01-01 00:00 UTC) failed while the VM was overloaded; it has not run since PostgreSQL got its reservation.
4. **[Phase 3](streaming.md#roadmap), silver**, on a new branch from `main` once the PR is merged:
   1. **Catalog level** that writes `bronze` and `silver`: `AccessLevel` and `grants_for` (`src/lakehouse/polaris`), the registry model, the level lists in `charts/lakehouse-core/templates/catalog.yaml` and `charts/polaris-init/templates/job.yaml`, then `catalog:` of `stream-jobs`, and `docs/contracts.md`.
   2. **Stream spec**: an optional silver table and a `silver.sql` next to `bronze.sql`; extend the S1 check to silver tables and dbt models.
   3. **Runner**: write bronze and silver from one read of Kafka in the same statement set. Silver is row-level only.
   4. **De-duplicate** the demo's silver on `event_id`. This is the first stateful operator, so it needs a state TTL and stable operator IDs (S6). Adding silver to a job that already has state must be tested.
   5. **dbt gold** on top of the demo's silver.
   6. **Exit tests**: one writer per table verified; an upgrade from a savepoint keeps the de-duplication state (phase 2 proved only the last-checkpoint path).
   - To decide first: the de-duplication window (how long a repeated event is still caught), and which gold table the demo should show.
5. **Slow recovery** ([phase 2 results](streaming.md#phase-2-results-2026-12-31)): 3 to 7 minutes after losing a pod on this VM. State from de-duplication may make it slower; measure again in phase 3.

**Starting up again:** `colima start lakehouse`, then `DOCKER_CONTEXT=colima-lakehouse docker start lakehouse-control-plane` (the node was stopped by hand), then wait for a load below 15 before anything else. The replica counts were left at Airbyte, Airflow, Trino and streaming 1, Superset 0. Airflow runs the schedules it missed, so consider scaling Airbyte to 0 until those finish. No stream is deployed: `make stream-up NAME=purchases_demo`. Do not run `make validate` while the whole platform is up; it overloads the VM.

With every service at 1 replica and no job running, about 740 MB is free, so keep Superset at 0 unless you need it. The local VM is short of **CPU**, not only memory. After a start or a scale-up the load passes 60 on 4 cores, health checks time out, and Airflow and Airbyte restart; runs started then fail. Wait until the load is below about 15 and all pods are ready. PostgreSQL had no CPU reserved and was restarted 44 times in 13 days, taking Airflow, Airbyte and Polaris with it; since 2026-12-31 it has a reservation and stayed up while Airbyte started (peak load 50, watched for under 10 minutes). Airflow's checks also allow for a slow start. Still open: Airbyte's server and workload launcher restart 2-3 times while starting, the PostgreSQL operator (120 restarts) has no reservation, and Airflow tasks that start before its API server is ready still fail and retry. When Airflow comes back after a pause it also runs what it missed, so bring Airbyte back only once those runs are done.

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
5. **Airbyte sizing**: a `faker_demo` sync reserved 768 MiB on 2026-12-31, not the ~4 GiB noted earlier. Confirm with a real source.
6. **Hardening**: default `admin/admin` for Superset and Airflow, NetworkPolicies, ingress + TLS, per-component DB roles, pin Redis image by digest.
7. **Scale**: benchmarks at SF10+ on a multi-node cluster; Trino worker scale-out curves.
8. **Reliability on a real cluster**: 3 Kafka brokers, 2 Polaris replicas, spread rules, multi-zone Postgres in Terraform, and `schema_registry_db` in the Terraform database lists. None is set yet.
9. **Stream processing**: phases 1 and 2 done; see [streaming.md](streaming.md). Gaps: TLS on the broker, registry authentication.
10. **Table maintenance**: on ([maintenance.md](maintenance.md)). Open: orphan deletion, alerts.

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
| Airbyte sync pod Pending | Not enough free memory: scale Superset down or use a bigger VM |
| Airbyte pods restart together, over and over | Killed by their health checks before the JVMs are up. Startup allowances are in `components/airbyte/values.yaml.gotmpl`; wait for the load to fall |
| Any smoke failure | `make smoke SMOKE_ARGS='-k <name> -x'`; each test names the component it covers |
