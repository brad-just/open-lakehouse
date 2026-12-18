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
.PHONY: help doctor validate lint cluster-up cluster-down up down diff status test bench bench-report new-component images

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-16s\033[0m %s\n",$$1,$$2}'

doctor: ## Check required tools and cluster connectivity
	@scripts/doctor.sh

validate: ## Static checks (schemas, graph, backends, secrets, terraform fmt/validate, shell syntax). No cluster needed
	@python3 scripts/validate.py
	@scripts/lint.sh

lint: validate ## Alias for validate

cluster-up: ## Create the local kind cluster (PROFILE=local only)
	@kind get clusters 2>/dev/null | grep -qx $(CLUSTER) || kind create cluster --config $(KIND_CONFIG)
	@kubectl config use-context kind-$(CLUSTER)

cluster-down: ## Delete the local kind cluster (DESTRUCTIVE: removes all local data)
	@kind delete cluster --name $(CLUSTER)

up: validate ## Deploy the platform for PROFILE (COMPONENT=name to deploy one)
	@helmfile -e $(PROFILE) $(if $(COMPONENT),-l component=$(COMPONENT)) apply --skip-diff-on-install --suppress-secrets

diff: ## Show what `up` would change
	@helmfile -e $(PROFILE) $(if $(COMPONENT),-l component=$(COMPONENT)) diff --suppress-secrets

down: ## Uninstall releases for PROFILE (keeps namespaces/PVs; DESTRUCTIVE to running services)
	@helmfile -e $(PROFILE) $(if $(COMPONENT),-l component=$(COMPONENT)) destroy

status: ## Release + pod status
	@helmfile -e $(PROFILE) status 2>/dev/null | head -40 || true
	@kubectl get pods -A --field-selector=status.phase!=Running,status.phase!=Succeeded 2>/dev/null || true

test: ## Run smoke tests for every enabled component (helm test)
	@scripts/smoke.sh $(PROFILE)

bench: ## Run a benchmark: make bench SUITE=tpch ENGINE=trino SF=1
	@bench/run.sh $(SUITE) $(ENGINE) $(SF) $(PROFILE)

bench-report: ## Summarise results in bench/results/ as Markdown
	@python3 bench/runner/report.py bench/results

new-component: ## Scaffold a component: make new-component NAME=foo
	@scripts/new-component.sh $(NAME)

images: ## Build container images locally (spark, superset, bench)
	docker build -f docker/spark/Dockerfile -t open-lakehouse/spark:dev .
	docker build -f docker/spark/Dockerfile --target bench -t open-lakehouse/spark-bench:dev .
	docker build -t open-lakehouse/superset:dev docker/superset
	docker build -t open-lakehouse/airbyte-minio-stub:dev docker/airbyte-minio-stub
	docker build -t open-lakehouse/bench:dev -f docker/bench/Dockerfile .
