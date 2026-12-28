# Python review against the guidelines

Reviewed against the "Python guidelines" in [AGENTS.md](../AGENTS.md): uv, interfaces (ABC / Protocol), dataclasses, pydantic at boundaries, type hints, docstrings. The first review (22 files, about 1,640 lines) found most code procedural, dict-based and untyped. This page records what the refactor changed and what remains.

## What changed

| Before | After |
|---|---|
| `pipeline.yaml`, registry, profiles, suites and bench results parsed as dicts in several places, plus hand-written JSON Schemas | One pydantic model each in `lakehouse.models`; `schemas/*.json` are **generated** from them (`make schemas`, drift checked in CI) |
| `scripts/validate.py`: 140 lines of top-level code with a global `errors` list | `lakehouse.checks`: a `Check` ABC with `RegistryCheck`, `ProfileCheck`, `PipelineCheck`, `SecretScan`; `scripts/validate.py` is a 6-line entry point |
| Airbyte helper: module functions, a global token, if/elif auth | `lakehouse.airbyte`: `AirbyteClient` with an injected `Authenticator` (`NoAuth`, `BearerTokenAuth`, `ClientCredentialsAuth`) and `JsonTransport`; adding an auth scheme is one class |
| Bench: two duplicated scripts, dict results, `pip` image | `lakehouse.bench`: `QueryEngine` ABC (`TrinoEngine`), `DataLoader` ABC (`TrinoConnectorLoader`, `ClickBenchLoader`), `SuiteRun` ABC (`SequentialRun`, `ConcurrentRun`, `IcebergWriteRun`), `BenchRunner`, typed `BenchResult`; image built with uv from `uv.lock` |
| `load_file.py`: functions, global `forwards` list | `TableReader` ABC (CSV, TSV, Parquet, JSON lines), `PortForward` context manager, `Kubectl`, `LoadRequest` dataclass, `IcebergLoader` |
| Smoke `env.py`: dict registry/profile, module-level port-forward dict | typed `Registry`/`Profile`, `KubeClients` dataclass, `PortForwardManager` class |
| Env vars read ad hoc with `os.environ.get` | `AirbyteSettings`, `DbtPodSettings`, `BenchSettings`: pydantic models with `from_env` |
| No type checking, docstring or lint rules | `mypy --strict`, `ruff` (Google docstrings, annotations, bugbear, bandit, simplify) and 22 unit tests, run by `make lint` and CI |

## Decisions worth knowing
- **Settings are plain pydantic models, not `pydantic-settings`.** The DAG code runs in the stock Airflow image, which has pydantic but not `pydantic-settings`.
- **The DAGs import the shared package by path.** git-sync checks out the whole repository, so `dags/pipelines.py` puts `src/` on `sys.path` and imports `lakehouse`. Only packages already in the Airflow image (pydantic, PyYAML, requests) may be used by code the DAGs import.
- **`bench/spark_runner.py` stays standalone (standard library + PySpark).** The Spark image has no pydantic. It is still class-based and typed, and its output is validated on the host against `BenchResult`, so both engines share one result format.
- **`docker/superset`** keeps `pip` on top of the upstream image (third-party base).

## Still open
- `tests/smoke/tests/*` have no docstrings or annotations on test functions (rules relaxed for tests). Fixtures in `conftest.py` are untyped.
- Silver/gold SQL, dbt and Terraform are outside this review.
- The smoke suite is its own uv project that depends on `lakehouse` by path; folding it into a uv workspace would give one lockfile.
