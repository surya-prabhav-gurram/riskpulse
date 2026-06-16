# RiskPulse Makefile
# ==================
# Convenience targets wrapping the build / test / deploy / local-dev flows.
# Run `make help` for a summary.

SHELL := /bin/bash
.DEFAULT_GOAL := help

# Prefer a local virtualenv interpreter if one exists, else fall back to
# python3 on PATH. Override explicitly with `make <target> PY=/path/to/python`.
PY ?= $(shell [ -x .venv/bin/python3 ] && echo .venv/bin/python3 || echo python3)
PIP ?= $(PY) -m pip

.PHONY: help
help: ## Show this help
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| sort \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

# ── Build ────────────────────────────────────────────────────────────────────
.PHONY: build-layer
build-layer: ## Build the Java shard-router Lambda layer zip
	bash scripts/build.sh

# ── Tests ────────────────────────────────────────────────────────────────────
.PHONY: test
test: test-python test-java ## Run all tests (Python + Java)

.PHONY: test-python
test-python: ## Run Python unit tests (handlers + scoring; integration tests skip if no containers)
	$(PY) -m unittest discover -s lambda/tests -p 'test_*.py' -v

.PHONY: test-integration
test-integration: ## Run integration tests against local Redis + DynamoDB Local
	$(PY) -m unittest lambda.tests.test_integration_local -v

.PHONY: test-glue
test-glue: ## Run Glue PySpark job tests (requires pyspark)
	$(PY) -m pytest glue/test_baseline_job.py -v || \
		$(PY) -m unittest glue.test_baseline_job -v

.PHONY: test-java
test-java: ## Run Java router tests (requires Maven)
	cd router && mvn -q test

# ── Benchmark ────────────────────────────────────────────────────────────────
.PHONY: benchmark
benchmark: ## Run the consistent-hash ring benchmark
	$(PY) scripts/benchmark.py --keys 50000 --nodes 3 --vnodes 150 --test-migration

# ── Local dev (no AWS) ───────────────────────────────────────────────────────
.PHONY: local-up
local-up: ## Start local Redis + DynamoDB Local containers
	docker compose up -d

.PHONY: local-down
local-down: ## Stop local containers
	docker compose down

.PHONY: local-init
local-init: ## Create the local DynamoDB tables
	$(PY) scripts/local_init.py

.PHONY: local-demo
local-demo: ## Run the offline end-to-end scoring demo
	$(PY) scripts/local_demo.py

.PHONY: deps-local
deps-local: ## Install Python deps needed for local dev + integration tests (redis, boto3)
	$(PIP) install redis boto3

.PHONY: local
local: deps-local local-up ## Install deps, bring up local stack, init tables, run the demo
	@echo "Waiting for containers to become healthy..."; sleep 5
	$(MAKE) local-init
	$(MAKE) local-demo

# ── Deploy ───────────────────────────────────────────────────────────────────
.PHONY: deps
deps: ## Install CDK Python dependencies
	$(PIP) install -r infra/requirements.txt

.PHONY: bootstrap
bootstrap: ## Bootstrap CDK in the target account/region
	cd infra && cdk bootstrap

.PHONY: deploy
deploy: ## Deploy the stack (pass LAYER_ARN=...)
	bash scripts/deploy.sh --layer-arn "$(LAYER_ARN)"

.PHONY: diff
diff: ## Preview CDK changes (pass LAYER_ARN=...)
	bash scripts/deploy.sh --layer-arn "$(LAYER_ARN)" --diff-only

.PHONY: destroy
destroy: ## Tear down all AWS resources
	bash scripts/deploy.sh --destroy

# ── Smoke test ───────────────────────────────────────────────────────────────
.PHONY: smoke
smoke: ## Smoke-test a deployed stack (reads build/cdk-outputs.json)
	$(PY) scripts/loadgen.py --from-outputs build/cdk-outputs.json --smoke

.PHONY: clean
clean: ## Remove build artifacts
	rm -rf build router/target infra/cdk.out
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
