.PHONY: install lint format test check run up down reset

install:
	uv sync
	uv run pre-commit install

lint:
	uv run ruff check .
	uv run ruff format --check .
	uv run sqlfluff lint sql

format:
	uv run ruff format .
	uv run ruff check --fix .
	uv run sqlfluff fix sql

test:
	uv run pytest

check: lint test

# Whole case-study month into warehouse/dev.db, without Airflow.
run:
	uv run flix-spend run --start 2025-01-01 --end 2025-01-31

up:
	docker compose up -d

down:
	docker compose down

# Wipes the Airflow metadata DB and the SQLite warehouse.
reset:
	docker compose down -v
	rm -f warehouse/*.db
