# open-lakehouse — agent guide

A Kubernetes-native open lakehouse: Airbyte → Iceberg (Nessie catalog) on object storage, Spark (operator), Trino, Airflow, Superset.
Runs 100% in-cluster (SeaweedFS + CloudNativePG) or against cloud backends (Azure ADLS/Flexible Server, AWS S3/RDS) by switching a **profile**.

## Mental model (read this first)
1. **Registry** (`components/registry.yaml`) lists components, pinned chart versions, dependencies (`needs`), and which backend contracts they `use`.
2. **Profile** (`profiles/<env>/profile.yaml`) selects backends: `storage` (seaweedfs|s3|adls), `postgres` (in-cluster|aws-rds|azure-flexible), `secrets`.
3. **Contracts** (`docs/contracts.md`): components never talk to a cloud directly. They read Secret `<component>-db` and Secret `lakehouse-storage` (or workload identity). The `platform` chart (`charts/lakehouse-core`) produces these from whichever backend the profile selects.
4. **Helmfile** (`helmfile.yaml.gotmpl`) generates releases from the registry and layers values:
   `components/<c>/values.yaml.gotmpl` → `backends/<kind>/<backend>/<c>.yaml.gotmpl` → `profiles/<env>/values/<c>.yaml.gotmpl`.

## Commands (always prefer these over hand-rolled kubectl/helm)
| Goal | Command |
|---|---|
| Check tools | `make doctor` |
| Static validation (no cluster) | `make validate` — **run before every commit** |
| Format (Black + JSON, line length 120) | `make fmt` (CI runs `make fmt-check`) |
| Local cluster + platform | `make cluster-up && make up PROFILE=local` |
| Preview changes | `make diff PROFILE=<p> [COMPONENT=c]` |
| Smoke test | `make test PROFILE=<p>` |
| Benchmark | `make bench SUITE=tpch ENGINE=trino SF=1` then `make bench-report` |
| New component | `make new-component NAME=foo` (or the `add-component` skill) |

## Hard rules (enforced by `make validate`, CI, or `.claude/settings.json`)
- **Pin everything**: exact chart versions in the registry, image tags by SHA/semver — never `latest`.
- **No secrets in git**: values files reference Secrets only; `validate.py` scans for obvious leaks. Never put real account IDs, endpoints, or tfvars in the repo — profiles use `CHANGE_ME`.
- **Backend-neutral components**: cloud-specific config belongs in `backends/` or `terraform/`, never in `components/`.
- **Every storage backend must provide a file for every component that `uses: [storage]`** (validated).
- **Deploy order comes from `needs`**, not from scripts.
- **Destructive ops need a human**: `make down`, `cluster-down`, `terraform apply/destroy`, namespace/PVC deletion. Propose, show the plan, wait.
- Tag every cloud resource `project`, `environment`, `managed-by=terraform`. No hardcoded regions/names in Terraform.
- Leave `# TODO:` for deferred tuning; don't invent values you can't verify (chart keys, versions) — say so in the PR.

## Guidelines (judgment calls)
- Prefer the smallest change that keeps `make validate` green; extend via the registry/backends rather than editing the Helmfile.
- Resource sizing in `profiles/<env>/values/`; the base component values stay minimal.
- When a chart's value keys are uncertain, check `helm show values <repo>/<chart> --version <pinned>` rather than guessing.
- Document new backends/components in `docs/` in the same change.

## Where things live
`components/` registry + per-component values · `backends/` per-backend values · `profiles/` env selection + sizing · `charts/lakehouse-core/` contract chart ·
`terraform/modules/{azure,aws}` cloud backends · `bench/` benchmark framework · `docker/` images · `scripts/` deterministic helpers · `.claude/` skills, commands, hooks · `docs/`.

Claude Code users: skills in `.claude/skills/`, commands in `.claude/commands/` (`/up`, `/down`, `/doctor`, `/bench`).
