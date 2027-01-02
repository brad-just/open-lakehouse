# open-lakehouse — deterministic entrypoints. Skills and humans both call these.
# `make help` lists targets. All targets are idempotent unless noted.
PROFILE   ?= local
COMPONENT ?=
SUITE     ?= tpch
ENGINE    ?= trino
SF        ?= 1
CLUSTER   ?= lakehouse
KIND_CONFIG ?= kind/kind-config.yaml   # use kind/kind-ci.yaml for a single node / small machines

.DEFAULT_GOAL := help
.PHONY: help doctor validate lint fmt fmt-check hooks precommit schemas unit cluster-up cluster-down up down diff status smoke test bench bench-report new-component images load-images ui creds sql logs demo-data load-file ingest-plan ingest-apply ingest-defs pipelines-validate run-pipeline dbt events stream-up stream-send stream-down quickstart

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-16s\033[0m %s\n",$$1,$$2}'

doctor: ## Check required tools and cluster connectivity
	@scripts/doctor.sh

validate: ## Static checks (schemas, graph, backends, secrets, terraform fmt/validate, shell syntax). No cluster needed
	@scripts/py scripts/validate.py
	@scripts/lint.sh

lint: validate ## Alias for validate

cluster-up: ## Create the local kind cluster (PROFILE=local only)
	@kind get clusters 2>/dev/null | grep -qx $(CLUSTER) || kind create cluster --config $(KIND_CONFIG)
	@kubectl config use-context kind-$(CLUSTER)

cluster-down: ## Delete the local kind cluster (DESTRUCTIVE: removes all local data)
	@kind delete cluster --name $(CLUSTER)

fmt: ## Format Python (Black) and JSON
	@scripts/fmt.sh

fmt-check: ## Check formatting without changing files
	@scripts/fmt.sh --check

hooks: ## Install the git pre-commit and pre-push hooks (.pre-commit-config.yaml)
	@uv run --quiet pre-commit install --install-hooks

precommit: ## Run every pre-commit hook on all files
	@uv run --quiet pre-commit run --all-files

schemas: ## Regenerate schemas/*.json from the pydantic models
	@uv run --quiet --no-dev python scripts/gen-schemas.py

unit: ## Unit tests (no cluster)
	@uv run --quiet pytest -q

up: validate ## Deploy the platform for PROFILE (COMPONENT=name to deploy one)
	@scripts/preflight.py $(PROFILE) $(COMPONENT)
	@helmfile -e $(PROFILE) $(if $(COMPONENT),-l component=$(COMPONENT)) apply --skip-diff-on-install --suppress-secrets

diff: ## Show what `up` would change
	@helmfile -e $(PROFILE) $(if $(COMPONENT),-l component=$(COMPONENT)) diff --suppress-secrets

down: ## Uninstall releases for PROFILE (keeps namespaces/PVs; DESTRUCTIVE to running services)
	@helmfile -e $(PROFILE) $(if $(COMPONENT),-l component=$(COMPONENT)) destroy

status: ## Release + pod status
	@helmfile -e $(PROFILE) status 2>/dev/null | head -40 || true
	@kubectl get pods -A --field-selector=status.phase!=Running,status.phase!=Succeeded 2>/dev/null || true

smoke: ## Startup smoke suite for every enabled component (uv + pytest). SMOKE_ARGS='--fast' skips Spark/Airflow/Airbyte flows
	@cd tests/smoke && uv run lakehouse-smoke --profile $(PROFILE) $(SMOKE_ARGS)

test: smoke ## Alias for smoke

bench: ## Run a benchmark: make bench SUITE=tpch ENGINE=trino SF=1
	@bench/run.sh $(SUITE) $(ENGINE) $(SF) $(PROFILE)

bench-report: ## Summarise results in bench/results/ as Markdown
	@uv run --quiet --no-dev lakehouse-bench-report bench/results

new-component: ## Scaffold a component: make new-component NAME=foo
	@scripts/new-component.sh $(NAME)

images: ## Build container images locally (spark, superset, bench, dbt, flink)
	docker build -f docker/spark/Dockerfile -t open-lakehouse/spark:dev .
	docker build -f docker/spark/Dockerfile --target bench -t open-lakehouse/spark-bench:dev .
	docker build -t open-lakehouse/superset:dev docker/superset
	docker build -t open-lakehouse/airbyte-minio-stub:dev docker/airbyte-minio-stub
	docker build -t open-lakehouse/dbt:dev docker/dbt
	docker build -t open-lakehouse/bench:dev -f docker/bench/Dockerfile .
	docker build -t open-lakehouse/flink:dev -f docker/flink/Dockerfile .

load-images: ## Load locally built images into the kind cluster
	@for i in spark spark-bench superset bench airbyte-minio-stub dbt flink; do kind load docker-image open-lakehouse/$$i:dev --name $(CLUSTER); done

ui: ## Port-forward all enabled web UIs to localhost (Trino 8080, Superset 8088, Airflow 8081, Airbyte 8001, ...)
	@scripts/ui.sh

creds: ## Show default/generated credentials for the local profile
	@scripts/creds.sh

sql: ## Open an interactive Trino shell (or: make sql Q="select 1")
	@kubectl -n trino exec -it deploy/trino-coordinator -- trino --catalog iceberg $(if $(Q),--execute "$(Q)")

logs: ## Tail logs of a component: make logs COMPONENT=trino
	@scripts/logs.sh $(COMPONENT)

demo-data: ## Load TPC-H demo tables into iceberg.demo: make demo-data [SCALE=tiny|sf1]
	@scripts/demo-data.sh $(or $(SCALE),tiny)

load-file: ## Load a CSV/TSV/Parquet/JSON-lines file into Iceberg: make load-file FILE=data.csv [TABLE=schema.name] [MODE=create|append|replace]
	@test -n "$(FILE)" || { echo "usage: make load-file FILE=path [TABLE=schema.name] [MODE=create|append|replace]"; exit 1; }
	@scripts/load_file.py "$(FILE)" $(if $(TABLE),--table $(TABLE)) $(if $(MODE),--mode $(MODE))

ingest-plan: ## Show what Terraform would change in Airbyte for pipelines/*/pipeline.yaml
	@scripts/ingest-apply.sh plan

ingest-apply: ## Register pipelines/*/pipeline.yaml in Airbyte (sources, bronze destination, connections) via Terraform
	@scripts/ingest-apply.sh apply

ingest-defs: ## List Airbyte source/destination connector ids for pipeline.yaml (needs Airbyte running)
	@scripts/ingest-defs.sh $(FILTER)

pipelines-validate: ## Validate pipeline definitions only
	@scripts/py scripts/validate.py

events: ## Publish synthetic events: make events ARGS='--count 100' (add --bootstrap-servers host:port for Kafka)
	@uv run --quiet --extra streaming lakehouse-events $(ARGS)

stream-up: ## Build the Flink image and run one stream (kind only): make stream-up NAME=purchases_demo
	@PROFILE=$(PROFILE) scripts/stream.sh up $(NAME)

stream-send: ## Publish synthetic events to a stream: make stream-send NAME=purchases_demo ARGS='--count 1000'
	@PROFILE=$(PROFILE) scripts/stream.sh send $(NAME) $(ARGS)

stream-down: ## Stop a stream (kind only; keeps its table, topics and checkpoints): make stream-down NAME=purchases_demo
	@PROFILE=$(PROFILE) scripts/stream.sh down $(NAME)

dbt: ## Run a dbt command in the dbt image, e.g. make dbt CMD=parse (parse needs no Trino; build/run need TRINO_HOST reachable)
	@docker run --rm -e TRINO_HOST -e TRINO_PORT -e TRINO_USER -v "$(CURDIR):/repo:ro" open-lakehouse/dbt:dev $(CMD)

run-pipeline: ## Trigger a pipeline DAG and wait: make run-pipeline NAME=faker_demo
	@scripts/dag-run.sh pipeline_$(NAME)

quickstart: cluster-up images load-images up smoke ## Everything from scratch on a laptop: cluster, images, deploy, smoke test
