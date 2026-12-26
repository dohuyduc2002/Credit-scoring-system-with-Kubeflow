# The checks Jenkins and GitHub Actions run. Needs uv, Java 17+, PostgreSQL with pgvector,
# redis-server, clickhouse, agentgateway, bifrost-http, kustomize and kubeconform on PATH
# (infra/jenkins/install-tools.sh installs the last five).
SHELL := /bin/bash
.SHELLFLAGS := -o pipefail -c
.DEFAULT_GOAL := test

UV ?= uv
RUFF := $(UV)x ruff@0.16.9
SHELLCHECK := $(UV)x --from shellcheck-py==0.11.0.1 shellcheck
PYTEST_COV := --with pytest-cov==7.1.0
INFRA_PYTEST := $(UV) run --no-project --with pytest --with pyyaml pytest
TERRAFORM_DIRS := infra/terraform/gke infra/terraform/aks infra/terraform/azure_vm
export PYTHONDONTWRITEBYTECODE := 1
export CLICKHOUSE_BINARY ?= $(shell command -v clickhouse)
export CLICKHOUSE_BIN ?= $(CLICKHOUSE_BINARY)
# Kafka, Flink and connector jars, downloaded once by tests/streaming/e2e/fetch.py.
export STREAMING_E2E_HOME ?= $(HOME)/.cache/credit-streaming-e2e
export KAFKA_HOME ?= $(STREAMING_E2E_HOME)/kafka
# The virtual environments of the orchestration suites.
export CREDIT_VENVS ?= $(HOME)/.cache/credit-venvs
# For suites that start real servers: a skipped test fails the target.
NO_SKIPS = 2>&1 | awk '{ print; fflush() } /[0-9]+ skipped/ { found = 1 } END { exit found }'

# The dbt packages of packages.yml, installed into the project that dbt parses.
DBT_PACKAGES := data_platform/dbt/dbt_packages/dbt_context_engineering/dbt_project.yml

.PHONY: lint test test-data test-orchestration test-ml test-features test-streaming test-agents test-analytics \
	test-integration test-infra jenkins-check smoke-agents smoke-ml smoke-platform dbt-parse validate terraform-validate images push-images

lint:
	$(RUFF) check --select E4,E7,E9,F,I --target-version py312 --per-file-ignores 'tests/**:E402' \
		--extend-exclude infra/kubeflow/manifests ai_platform data_platform infra tests scripts
	$(SHELLCHECK) infra/install.sh infra/jenkins/install-tools.sh tests/cluster/agent_smoke.sh \
		tests/cluster/platform_smoke.sh tests/cluster/ml_smoke.sh tests/cluster/lib.sh \
		tests/jenkins/check.sh \
		infra/kubernetes/data-platform/10-databases.sh

test: test-data test-orchestration test-ml test-features test-streaming test-agents test-analytics \
	test-integration test-infra

# One kagent turn on a throwaway kind cluster; needs Docker on a cgroup v2 host.
smoke-agents:
	tests/cluster/agent_smoke.sh

# The Jenkins images, the Jenkinsfile and the suites inside the agent image; needs Docker.
jenkins-check:
	tests/jenkins/check.sh

# The model from data to a prediction, through Kubeflow Pipelines and KServe.
smoke-ml:
	tests/cluster/ml_smoke.sh

# make smoke-platform PART=monitoring|openmetadata
smoke-platform:
	tests/cluster/platform_smoke.sh $(PART)

$(DBT_PACKAGES): data_platform/dbt/packages.yml data_platform/dbt/package-lock.yml
	cd data_platform && $(UV) run --frozen dbt deps --project-dir dbt --profiles-dir dbt
	touch $@

test-data: $(DBT_PACKAGES)
	$(UV) run --locked --project data_platform $(PYTEST_COV) pytest tests/data_platform -rs \
		--cov=data_platform.generation --cov=data_platform.ingestion \
		--cov=data_platform.storage --cov=data_platform.manifest --cov=data_platform.semantic --cov-fail-under=80 $(NO_SKIPS)

# DAG, compose-stack, Metabase and OpenMetadata suites, each in its own environment.
test-orchestration: $(DBT_PACKAGES)
	data_platform/orchestration/test.sh -rs $(NO_SKIPS)

test-ml:
	$(UV) run --locked --project tests/ml $(PYTEST_COV) pytest tests/ml \
		--cov=ai_platform.ml --cov=ai_platform.serving \
		--cov-config=tests/ml/.coveragerc --cov-fail-under=80

test-features:
	$(UV) run --locked --project tests/features pytest tests/features -rs $(NO_SKIPS)

$(STREAMING_E2E_HOME)/.fetched: tests/streaming/e2e/fetch.py
	$(UV) run --no-project python $< $(STREAMING_E2E_HOME)
	touch $@

# -m "" adds the end-to-end pipeline, which pytest.ini leaves out by default.
test-streaming: $(STREAMING_E2E_HOME)/.fetched $(DBT_PACKAGES)
	$(UV) run --locked --project data_platform/streaming pytest -c tests/streaming/pytest.ini \
		-m "" -rs tests/streaming $(NO_SKIPS)

test-agents: $(STREAMING_E2E_HOME)/.fetched
	$(UV) run --frozen --project ai_platform/agents $(PYTEST_COV) pytest -c tests/agents/pytest.ini \
		tests/agents -rs --cov=ai_platform.agents --cov-fail-under=80 $(NO_SKIPS)

# Its fake MCP server runs in the ai_platform/agents environment (tests/analytics/conftest.py).
test-analytics:
	$(UV) run --frozen --project ai_platform/analytics $(PYTEST_COV) pytest -c tests/analytics/pytest.ini \
		tests/analytics -rs --cov=ai_platform.analytics --cov-fail-under=80 $(NO_SKIPS)

# The whole chain, every component in its own environment (tests/integration/README.md).
test-integration: $(STREAMING_E2E_HOME)/.fetched $(DBT_PACKAGES)
	tests/integration/test.sh -rs $(NO_SKIPS)

test-infra:
	$(INFRA_PYTEST) tests/infra

dbt-parse: $(DBT_PACKAGES)
	cd data_platform && $(UV) run --frozen dbt parse --project-dir dbt --profiles-dir dbt

validate:
	$(INFRA_PYTEST) tests/infra/test_manifests.py

# Build every image the manifests use, and push them after `docker login`. Jenkins does this for changes.
REGISTRY ?= docker.io/microwave1005
TAG ?= 0.1.0
LIST_IMAGES = PYTHONPATH=infra/jenkins python3 -c \
	'import changed; print(*(" ".join(i) for i in changed.IMAGES.items()), sep="\n")'

images:
	$(LIST_IMAGES) | while read -r name file; do \
		docker build -f "$$file" -t "$(REGISTRY)/$$name:$(TAG)" . || exit 1; \
	done

push-images:
	$(LIST_IMAGES) | while read -r name file; do docker push "$(REGISTRY)/$$name:$(TAG)" || exit 1; done

terraform-validate:
	for dir in $(TERRAFORM_DIRS); do \
		terraform -chdir=$$dir fmt -check -recursive && \
		terraform -chdir=$$dir init -backend=false -input=false && \
		terraform -chdir=$$dir validate || exit 1; \
	done
