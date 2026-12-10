.DEFAULT_GOAL := help
.PHONY: help all install lint format test check run up down logs reset

help: ## List the available commands
	@grep -E '^[a-z]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-8s %s\n", $$1, $$2}'

all: install check run ## Local one-liner: install, lint, test, then run January 2025 into warehouse/dev.db

install: ## Create .venv with Python 3.12 and the dev tools
	uv sync

lint: ## ruff + sqlfluff
	uv run ruff check .
	uv run ruff format --check .
	uv run sqlfluff lint sql

format: ## Auto-fix Python and SQL style
	uv run ruff format .
	uv run ruff check --fix .
	uv run sqlfluff fix sql

test: ## Unit and integration tests
	uv run pytest

check: lint test ## Everything CI runs

run: ## Run the pipeline for January 2025 without Airflow (warehouse/dev.db)
	uv run flix-spend run --start 2025-01-01 --end 2025-01-31

up: ## Docker one-liner: start Airflow and backfill the case-study period (warehouse/prod.db)
	docker compose up -d

down: ## Stop Airflow (keeps data)
	docker compose down

logs: ## Follow the scheduler logs
	docker compose logs -f airflow-scheduler

reset: ## Stop Airflow and delete its metadata DB and the SQLite warehouse
	docker compose down -v
	rm -f warehouse/*.db
