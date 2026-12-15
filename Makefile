.DEFAULT_GOAL := help
# Spark 4 needs Java 17/21; use Homebrew's JDK 17 for local tests when present.
JDK17 := /opt/homebrew/opt/openjdk@17
export JAVA_HOME := $(if $(wildcard $(JDK17)),$(JDK17),$(JAVA_HOME))
SPARK := docker compose run --rm -T spark
SPARK_EXPORT := docker compose run --rm -T -v $(CURDIR)/data/databricks:/out spark
# Local settings and demo credentials (created from .env.example on first run).
-include .env
export

.env:
	cp .env.example .env
.PHONY: help install fmt lint typecheck test check up down seed psql connector topics bronze pipeline stream verify quality metrics integration optimize airflow airflow-check tf-check dbx-export dbx-validate dbx-deploy dbx-upload dbx-run databricks sql demo clean

help: ## List targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

install: ## Create .venv and install deps (needs uv)
	uv sync

fmt: ## Auto-format and fix lint
	uv run ruff format .
	uv run ruff check --fix .

lint: ## Lint and format check
	uv run ruff check .
	uv run ruff format --check .

typecheck: ## mypy (strict)
	uv run mypy

test: ## Unit tests
	uv run pytest tests/unit

check: lint typecheck test ## Everything CI runs

up: .env ## Start the local stack and create the lake bucket
	docker compose up -d --wait
	docker compose exec -T seaweedfs sh -c "echo 's3.bucket.list' | weed shell -master=127.0.0.1:9333 | grep -qw $(LAKE_BUCKET) \
	  || echo 's3.bucket.create -name $(LAKE_BUCKET)' | weed shell -master=127.0.0.1:9333 >/dev/null"

down: ## Stop the stack and delete its volumes
	docker compose down -v

seed: .env ## Generate source traffic (EVENTS=300)
	uv run python -m cdc_lakehouse.generator --events $(or $(EVENTS),300)

psql: ## Open psql on the source database
	docker compose exec postgres psql -U shop -d shop

connector: ## Register/update the Debezium connector (idempotent PUT)
	curl -sf -X PUT -H 'Content-Type: application/json' \
	  --data @connectors/shop-postgres.json localhost:8083/connectors/shop-postgres/config >/dev/null
	@sleep 3; curl -s localhost:8083/connectors/shop-postgres/status; echo

topics: ## List Kafka topics
	docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

bronze: ## Kafka -> bronze Delta (ONCE=1 to stop when caught up)
	$(SPARK) /app/jobs/bronze.py $(if $(ONCE),--once,)

sql: ## Query the lake: make sql Q="select ..."
	$(SPARK) /app/jobs/query.py "$(Q)" 2>/dev/null

pipeline: ## Kafka -> bronze -> silver, catch up then stop
	$(SPARK) /app/jobs/pipeline.py --once

stream: ## Kafka -> bronze -> silver, continuously (Ctrl-C to stop)
	$(SPARK) /app/jobs/pipeline.py

verify: ## Compare silver with Postgres (non-zero exit on mismatch)
	$(SPARK) /app/jobs/verify.py 2>/dev/null

quality: ## Quarantine bad rows, GX gates, rebuild gold (exit 1 if a gate fails)
	$(SPARK) /app/jobs/batch.py 2>/dev/null

metrics: ## Kafka lag, row counts, freshness (saved to meta/pipeline_metrics)
	$(SPARK) /app/jobs/metrics.py 2>/dev/null

integration: ## Integration test: PG update/delete -> silver (stack + connector must be up)
	docker compose build -q spark
	uv run pytest -m integration tests/integration

optimize: ## OPTIMIZE + VACUUM every Delta table
	$(SPARK) /app/jobs/maintenance.py optimize 2>/dev/null
	$(SPARK) /app/jobs/maintenance.py vacuum 2>/dev/null

airflow: .env ## Start Airflow (UI: http://localhost:8080, no login)
	docker compose build -q spark
	docker compose --profile airflow up -d airflow

airflow-check: ## Fail if any DAG has an import error
	docker compose exec airflow airflow dags list-import-errors -o plain | grep -q "No data found" \
	  || (docker compose exec airflow airflow dags list-import-errors; exit 1)

tf-check: ## Terraform fmt + validate + tflint + checkov (no AWS creds, nothing deployed)
	cd infra/terraform && terraform fmt -check -recursive && terraform init -backend=false -input=false >/dev/null \
	  && terraform validate && tflint --init >/dev/null && tflint && checkov -d . --framework terraform --quiet --compact

DBX_CATALOG ?= workspace
DBX_SCHEMA ?= cdc_lakehouse

dbx-export: ## Export Kafka records (from bronze) to data/databricks/cdc_events for a Databricks replay
	docker compose build -q spark
	rm -rf data/databricks && mkdir -p data/databricks
	$(SPARK_EXPORT) /app/jobs/export_records.py /out/cdc_events 2>/dev/null

dbx-validate: ## Validate the Databricks bundle (needs DATABRICKS_HOST/TOKEN in .env)
	databricks bundle validate

dbx-deploy: ## Build the wheel, deploy schema, volumes and job to Databricks
	databricks bundle deploy

DBX_VOLUMES := dbfs:/Volumes/$(DBX_CATALOG)/$(DBX_SCHEMA)

dbx-upload: ## Fresh replay: clear the Databricks lake + landing volumes, upload the export
	for p in landing/cdc_events lake/bronze lake/silver lake/gold lake/quarantine lake/meta lake/_checkpoints; do \
	  databricks fs rm -r $(DBX_VOLUMES)/$$p 2>/dev/null || true; done
	databricks fs cp -r data/databricks/cdc_events $(DBX_VOLUMES)/landing/cdc_events

dbx-run: ## Run the Databricks job and wait for it
	databricks bundle run cdc_pipeline

databricks: dbx-export dbx-deploy dbx-upload dbx-run ## Everything above, in order

demo: .env ## End-to-end demo: stack up, CDC, bronze, silver, live update/delete, verify
	./scripts/demo.sh

clean: ## Remove caches
	rm -rf .mypy_cache .ruff_cache .pytest_cache
