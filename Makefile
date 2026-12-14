.DEFAULT_GOAL := help
.PHONY: help install fmt lint typecheck test check up down seed psql connector topics demo clean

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

up: ## Start the local stack
	docker compose up -d --wait

down: ## Stop the stack and delete its volumes
	docker compose down -v

seed: ## Generate source traffic (EVENTS=300)
	uv run python -m cdc_lakehouse.generator --events $(or $(EVENTS),300)

psql: ## Open psql on the source database
	docker compose exec postgres psql -U shop -d shop

connector: ## Register/update the Debezium connector (idempotent PUT)
	curl -sf -X PUT -H 'Content-Type: application/json' \
	  --data @connectors/shop-postgres.json localhost:8083/connectors/shop-postgres/config >/dev/null
	@sleep 3; curl -s localhost:8083/connectors/shop-postgres/status; echo

topics: ## List Kafka topics
	docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

demo: ## End-to-end demo (ready after milestone 5)
	@echo "Not built yet: see PROGRESS.md"

clean: ## Remove caches
	rm -rf .mypy_cache .ruff_cache .pytest_cache
