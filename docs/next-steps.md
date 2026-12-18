# Next steps: testing and debugging

_Written at the end of the first bring-up session (2026-12-17). Update as items are done._

## Where things stand

| Area | State |
|---|---|
| `ci`/`local` profile on kind: SeaweedFS, CloudNativePG, Nessie, Trino, Spark operator | Deployed, smoke test passes |
| Superset, Airflow | Deployed, health + login + metadata DB verified. Not verified: Superset querying Trino, an Airflow DAG run |
| Airbyte | **Not working locally.** Control plane came up, but creating a connection failed: the `s3` storage type ignores `AWS_ENDPOINT_URL` and called **real AWS S3**. Release was uninstalled. Needs a MinIO-compatible image you choose (see below) |
| Benchmarks | Trino engine: TPC-H, TPC-DS (102/103), ClickBench (1 partition), Iceberg write, concurrency at SF 0.01. Spark engine: TPC-H SF 0.01 22/22 |
| Azure / AWS profiles and Terraform | Render and `terraform validate` only. Never applied |
| GitHub CI | Failed on every push until the last commit (Helm 4 on the runner broke `helm plugin install`). Tool versions were then pinned; check `gh run list` for the result |
| Branch protection on `main` | Requested, not yet applied (wait for green CI so required checks can pass) |

Uncommitted in `/Users/bradjust/open-lakehouse` when paused (check `git status`): Airbyte storage template change + `profiles/local` (Airbyte off by default), `scripts/airbyte-sync-test.sh` (never completed a run), and an **unbuilt, untested** edit to `docker/superset/Dockerfile` adding the `trino` driver.

## Resume the local environment

```bash
colima start lakehouse                      # profile created for this project: 4 CPU / 10 GB / 40 GB
docker start lakehouse-control-plane        # kind node (cluster was stopped, not deleted)
kubectl config use-context kind-lakehouse
kubectl get pods -A                         # give it a few minutes; Postgres + Nessie need to settle first
cd ~/open-lakehouse && make test PROFILE=local
```
If the node will not come back, recreate: `make cluster-up KIND_CONFIG=kind/kind-ci.yaml && make up PROFILE=local` (data is lost; benchmark tables must be reloaded by re-running the Trino benchmarks).
Machine changes made this session: Homebrew `helmfile` and `kind`; `helm-diff` v3.11.0 (the latest is incompatible with Helm 3.17); the Colima profile above (your `default` profile is untouched). Docker context is `colima-lakehouse`.

## Priorities

1. **CI green, then branch protection.** `gh run list --workflow CI`. Then protect `main` (proposal: PR required with 0 approvals, required checks `validate`, `secrets-scan`, `hadolint`, no force-push or deletion). Note that direct pushes to `main` stop working after that.
2. **Decide Airbyte's local object store.** Airbyte 1.9 can only log to S3/GCS/Azure or its own bundled MinIO StatefulSet. Official MinIO images are gone (Docker Hub repo missing, quay.io 401). Community builds exist (e.g. `pgsty/minio`, Chainguard) but I did not pull or run any: pick one you trust, pin the tag, set `images.airbyteMinio` in the local profile and `components.airbyte.enabled: true`. Alternatives: use real S3/Azure for Airbyte logs only, or drop Airbyte from local. Then run `scripts/airbyte-sync-test.sh` (Faker source to Postgres) and fix what it finds. Also confirm no more traffic goes to AWS.
3. **Build the startup smoke suite** (plan in `docs/smoke-suite-plan.md`); it replaces `scripts/smoke.sh`.
4. **Verify what is only assumed:** Superset to Trino query (needs the `trino` driver in the Superset image); an Airflow DAG on KubernetesExecutor (DAG delivery is a TODO); Spark TPC-DS and ClickBench; scale factor 1+.
5. **Finish the planned tooling and README usage section** (make targets `ui`, `creds`, `sql`, `logs`, `quickstart`, `airbyte-test`; a README "Using the platform" section). Not started beyond the plan.
6. **Cloud profiles:** dry-run `terraform plan` for Azure and AWS in a scratch account, then deploy. Expect chart-key fixes (ADLS auth in Trino/Nessie/Spark, Airbyte Azure secret).
7. **Hardening:** change default `admin/admin` for Superset and Airflow, NetworkPolicies, ingress + TLS, per-component DB roles, pin Redis image by digest, Renovate for registry chart versions.

## Debugging cheat-sheet

| Symptom | Look at |
|---|---|
| Release fails on `helmfile apply` | `helm -n <ns> list -a`; failed atomic installs roll back, so reproduce with `helmfile -e <p> -l component=<c> template` first |
| `no matches for kind` CRD errors | Use `--skip-diff-on-install` on first install (the Makefile does) |
| Pod pending / OOMKilled | `kubectl describe pod`; Trino heap must stay under the container limit (profiles set it) |
| Missing DB/storage secret | `kubectl -n <ns> get secret <component>-db lakehouse-storage`; then `kubectl -n lakehouse-system get cluster,database` |
| ImagePull errors | Check the tag exists (`docker manifest inspect`), then `kind load docker-image` for locally built images |
| Trino cannot reach the catalog | `kubectl -n nessie logs deploy/nessie`; Nessie REST path is `/iceberg/` on port 19120 |
| Spark job fails | `kubectl -n lakehouse-bench get sparkapplication`; `logs <job>-driver`; jobs only run in namespaces listed under `spark.jobNamespaces` |
| Airflow install hangs | Helm hooks + `--wait` deadlock: jobs must have `useHelmHooks: false` (already set) |
| Disk or memory pressure in the VM | `docker exec lakehouse-control-plane free -m`; the full stack needs about 8 GB, so scale Trino to 0 when testing other components |
