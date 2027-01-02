# open-lakehouse — agent guide

A Kubernetes-native open lakehouse for batch and streaming data, in Iceberg tables (Apache Polaris catalog) on object storage.
- **Batch**: Airbyte → bronze, dbt on Trino → silver and gold, orchestrated by Airflow.
- **Streaming**: Kafka (with a schema registry) → Flink → bronze and row-level silver, within seconds; dbt → gold on a schedule. A profile turns it on; today only `local` does.
- **Shared**: Trino and Superset for queries, Spark (operator) for jobs and table maintenance.

Runs 100% in-cluster (SeaweedFS + CloudNativePG) or against cloud backends (Azure ADLS/Flexible Server, AWS S3/RDS) by switching a **profile**.

## Mental model (read this first)
1. **Registry** (`components/registry.yaml`) lists components, pinned chart versions, dependencies (`needs`), and which backend contracts they `use`.
2. **Profile** (`profiles/<env>/profile.yaml`) selects backends: `storage` (seaweedfs|s3|adls), `postgres` (in-cluster|aws-rds|azure-flexible), `streaming` (none|strimzi), `secrets`.
3. **Contracts** (`docs/contracts.md`): components never talk to a cloud directly. They read Secret `<component>-db`, Secret `lakehouse-storage` (or workload identity) and, for Kafka, Secret `lakehouse-streaming`. The `platform` chart (`charts/lakehouse-core`) produces these from whichever backend the profile selects.
4. **Helmfile** (`helmfile.yaml.gotmpl`) generates releases from the registry and layers values:
   `components/<c>/values.yaml.gotmpl` → `backends/<kind>/<backend>/<c>.yaml.gotmpl` → `profiles/<env>/values/<c>.yaml.gotmpl`.

## Commands (always prefer these over hand-rolled kubectl/helm)
| Goal | Command |
|---|---|
| Check tools | `make doctor` |
| Static validation (no cluster) | `make validate` — **run before every commit** |
| Format (Black + JSON, line length 120) | `make fmt` (CI runs `make fmt-check`) |
| Install git hooks (once per clone) | `make hooks`; run all on demand with `make precommit` (pre-push also runs unit tests) |
| Unit tests / lint / types | `make unit`; `uv run ruff check .`; `uv run mypy` (strict) |
| Regenerate JSON Schemas from the models | `make schemas` (never edit `schemas/*.json` by hand) |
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

## Table maintenance (`docs/maintenance.md`)
Every Iceberg table is covered, found by listing the catalog. A table opts out only through its own properties.

## Streaming (read `docs/streaming.md` before any Kafka or Flink work)
A job is a directory under `streaming/` (`docs/flink-jobs.md`). Kafka, registry and Flink operator deploy only with `streaming.backend: strimzi`; `charts/stream-jobs` runs the streams in the profile's `streaming.jobs`. `make stream-up` starts one on kind.
Target latency is seconds; jobs are PyFlink (Python 3.12) with Flink SQL. Build in roadmap order and do not skip a phase's exit criteria. Rule IDs below are defined there.
- One writer per table (S1), checked by `make validate`. Flink writes `bronze`, and row-level `silver` for streaming sources; `gold` stays in dbt.
- Every stateful operator has a state TTL and a fixed ID (S6). Never set `allowNonRestoredState` to get past a failed restore: follow [the handover](docs/flink-jobs.md#when-the-old-state-does-not-fit).
- Append-only, with a declared schema and a dead-letter topic (S2, S7, S8).
- Flink, Iceberg runtime, Kafka connector and operator versions move together (S12). Verify compatibility; do not guess.
- Compaction and snapshot expiry ship with the first streaming job; expiry never outruns the longest tolerated outage (S10).

## Guidelines (judgment calls)
- Prefer the smallest change that keeps `make validate` green; extend via the registry/backends rather than editing the Helmfile.
- Resource sizing in `profiles/<env>/values/`; the base component values stay minimal.
- When a chart's value keys are uncertain, check `helm show values <repo>/<chart> --version <pinned>` rather than guessing.
- Document new backends/components in `docs/` in the same change.

## Python guidelines
Quality gates are enforced by pre-commit hooks (`.pre-commit-config.yaml`, installed with `make hooks`) and again in CI. Never bypass them with `--no-verify`; fix the finding.
Apply to every new Python component and to any file you substantially change. The shared code lives in the `lakehouse` package (`src/lakehouse`, root `pyproject.toml`); `docs/python-review.md` records the review and what is still open.
- **uv for everything**: every Python component is a uv project (`pyproject.toml` + committed `uv.lock`; PEP 723 inline metadata for single-file scripts). Run with `uv run`, add dependencies with `uv add`, install in images with `uv sync --frozen`. No `pip install`, no ad-hoc virtualenvs, no reliance on the host `python3`.
- **Object-oriented design with explicit interfaces**: model each capability as an abstract base class (`abc.ABC` + `@abstractmethod`) or `typing.Protocol`, and code against it, not against a concrete class. Concrete implementations are small, single-purpose classes that receive their collaborators through the constructor (dependency injection). Prefer composition over inheritance; no module-level mutable state or global singletons.
- **Dataclasses for plain data**: use `@dataclass(frozen=True, slots=True)` for internal value objects and results. Do not pass bare dicts or tuples between functions.
- **Pydantic for external data**: parse and validate everything that crosses a boundary (YAML/JSON files, environment variables, HTTP responses, CLI input) with pydantic v2 models (`BaseModel`; environment settings are plain models with a `from_env` constructor, because the Airflow image ships pydantic but not `pydantic-settings`). Fail at the boundary with a clear error; trust the typed object afterwards.
- **Type hints everywhere**: annotate all function signatures, return types and class attributes (modern syntax: `list[str]`, `X | None`). Keep the code clean under `mypy --strict` or `pyright`, where practical.
- **Documentation**: a module docstring stating purpose, and a Google-style docstring (`Args`, `Returns`, `Raises`) on every public class, function and method. Comments explain *why*, not what.
- **Readability**: Black (line length 120, `make fmt`) formatting; small functions; descriptive names; no bare `except`; raise specific exception types; use `logging`, not `print`, in library code.

## Where things live
`components/` registry + per-component values · `backends/` per-backend values · `profiles/` env selection + sizing · `charts/lakehouse-core/` contract chart ·
`terraform/modules/{azure,aws}` cloud backends · `streaming/` stream jobs · `bench/` benchmark framework · `docker/` images · `scripts/` deterministic helpers · `.claude/` skills, commands, hooks · `docs/`.

Claude Code users: skills in `.claude/skills/`, commands in `.claude/commands/` (`/up`, `/down`, `/doctor`, `/bench`).
