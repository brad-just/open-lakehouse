# Python review against the guidelines

Reviewed against the "Python guidelines" in [AGENTS.md](../AGENTS.md): uv, interfaces (ABC / Protocol), dataclasses, pydantic at boundaries, type hints, docstrings. 22 tracked `.py` files, about 1,640 lines. Nothing here has been refactored yet; the list is ordered by value.

## Summary

| Area | uv project | Interfaces (ABC) | Dataclasses | Pydantic | Type hints | Docstrings |
|---|---|---|---|---|---|---|
| `tests/smoke` | yes (`uv.lock`) | no | no | no | mostly | partial |
| `scripts/load_file.py` | yes (PEP 723) | no | no | no | partial | module only |
| `scripts/validate.py`, `profile-get.py`, `fmt-json.py` | no (`scripts/py` wrapper) | no | no | no (raw dicts + JSON Schema) | none | module only |
| `bench/runner/*` | no (`requirements.txt` + `pip` in the image) | no | no | no | none | partial |
| `dags/lakehouse_dags`, `dags/pipelines.py` | no (Airflow image provides deps) | no | no | no | partial | partial |
| `docker/dbt` | yes (`uv.lock`) | n/a | n/a | n/a | n/a | n/a |

Cross-cutting gaps: no type checker or docstring linter runs in CI (only Black); several scripts are procedural top-level code with module-level mutable state; dict-shaped data (registry, profiles, `pipeline.yaml`, suites, bench results, API responses) is read ad hoc, so the same structure is parsed by hand in three or four places.

## Findings

### 1. One typed model per external format (pydantic), shared by every consumer
- `pipeline.yaml` is parsed as a dict in `dags/pipelines.py`, `scripts/validate.py` and (as HCL) Terraform, and described a fourth time in `schemas/pipeline.schema.json`. Make a `PipelineSpec` pydantic model the source of truth, generate the JSON Schema from it (`model_json_schema()`), and have the DAG factory and validator use the model.
- Same for the registry and profiles (`env.py`, `validate.py`, `spark.py` each re-read them as dicts), suite definitions and bench results (`bench/runner/main.py`, `spark_runner.py` and `report.py` build and read the same result dict three times; `report.py` validates it with `jsonschema` instead).
- Environment variables are read with `os.environ.get` at import or call time in `dags/lakehouse_dags/config.py`, `dags/pipelines.py`, `bench/runner/main.py` and `env.py`. Replace with `pydantic-settings` classes.
- Airbyte API responses are untyped dicts (`airbyte.py`): model `Connection` and `Job`.

### 2. Interfaces and dependency injection
- **Airbyte auth** (`dags/lakehouse_dags/airbyte.py`): a module-level `_token` global plus an `_headers()` function with if/elif auth branches. Make `Authenticator` an ABC with `NoAuth`, `BearerAuth` and `ClientCredentialsAuth`, and an `AirbyteClient` class that takes one. This is also the auth seam promised in `docs/authentication.md`, so adding auth becomes a new class, not an edit.
- **Benchmark engines** (`bench/runner/main.py`, `spark_runner.py`): two scripts duplicating query loading, substitution, result assembly and marker printing. Introduce `Engine` (ABC: `execute(sql)`), `TrinoEngine`, `SparkEngine`; a `SuiteLoader` ABC (`ConnectorLoader`, `ClickBenchLoader`); a shared `Runner`. A new engine or suite then needs one class.
- **File readers** (`scripts/load_file.py`): `read_table` is an if-chain on the format string. Use a `TableReader` ABC with `Csv`, `Tsv`, `Parquet` and `JsonLines` implementations registered by extension.
- **Validation checks** (`scripts/validate.py`): a 140-line top-level script with a global `errors` list. Make `Check` an ABC (`RegistryCheck`, `GraphCheck`, `BackendCheck`, `PipelineCheck`, `SecretScan`) that returns findings, and a small runner.
- **Port-forwards** (`tests/smoke/.../env.py`, `scripts/load_file.py`): both manage `kubectl port-forward` processes with module-level state (`forwards` list, lru-cached helpers). Extract one `PortForward` context-manager class.

### 3. Dataclasses for internal values
- Bench `QueryResult`/`Timing`, load request (`load_file.py`), port-forward handle, check findings in `validate.py`, and the tuples returned by `_kube()` and `load_queries()` should be frozen dataclasses.

### 4. Type hints and docstrings
- No hints in `bench/runner/*`, `scripts/validate.py`, `profile-get.py`, `report.py`, `lakehouse_smoke.py`; partial in `airbyte.py` and `pipelines.py`. `tests/smoke` and `load_file.py` are closest to the standard.
- Public functions rarely have `Args`/`Returns`/`Raises`. Add them as each file is refactored.
- Bare `except Exception` swallows errors in `bench/runner/main.py::timed` (intentional: record and continue, but narrow it to query errors) and `spark_runner.py`.
- Smaller items: `datetime.utcnow()` is deprecated (use `datetime.now(UTC)`); `open()` without a context manager in the bench runner; `print` for results is deliberate (stdout markers) but other output should use `logging`; `report.py` still carries a Python 3.6 compatibility promise that no longer applies now that everything runs through uv.

### 5. uv everywhere
- `bench/runner` uses `requirements.txt` + `pip install` in `docker/bench/Dockerfile`: convert to a uv project with a lockfile, like `docker/dbt`.
- Repo tooling (`validate.py`, `report.py`, `profile-get.py`, `fmt-json.py`) runs through the `scripts/py` wrapper with `--with` flags: give `scripts/` a `pyproject.toml` and lockfile instead.
- `dags/` has no project. The Airflow image supplies Airflow itself, but a `dags/pyproject.toml` (Airflow as a dev dependency, plus pydantic) is needed for type checking and unit tests. Note pydantic and requests must also be present in the Airflow image: both are, but pin the check in a test.
- The Superset image (`docker/superset`) uses `pip` on top of the upstream image; leave as is (third-party base), but note the exception.

### 6. Tooling to enforce this
- Add `ruff` (docstring and annotation rules: `D`, `ANN`, plus `B`, `UP`) and `mypy --strict` (or `pyright`) on the new typed packages, wired into `make lint` and CI next to Black. Introduce them per package as it is refactored so CI does not go red all at once.
- There are no unit tests for the DAG helpers or the validator: the refactor is the moment to add them (the interfaces make them cheap with fakes).

## Suggested order
1. Shared pydantic models (`PipelineSpec`, registry, profile, bench result) in one small uv package, used by `validate.py`, the DAG factory, `report.py` and the smoke suite; generate the JSON Schemas from them.
2. `AirbyteClient` + `Authenticator`, with unit tests.
3. Bench runner rewrite around `Engine`/`SuiteLoader`, merged into one uv project and image.
4. `validate.py` as `Check` classes; `load_file.py` readers and `PortForward`.
5. Add ruff + mypy to CI as each package lands.
