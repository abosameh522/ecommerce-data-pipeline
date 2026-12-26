.PHONY: install build up up-headless down logs fetch fetch-synthetic fixture ingest verify-perf verify-e2e test test-dags test-integration lint format-check sql-lint dbt-parse

VENV ?= .venv
PYTHON ?= $(VENV)/bin/python
PYTEST ?= $(VENV)/bin/pytest
RUFF ?= $(VENV)/bin/ruff
SQLFLUFF ?= $(VENV)/bin/sqlfluff
DBT ?= $(VENV)/bin/dbt
BATCH_DATE ?= 2024-06-01

install:
	uv venv $(VENV) && uv pip install --python $(PYTHON) -e ".[dev]"

build:
	docker compose build

up:
	docker compose --profile ui up -d

up-headless:
	docker compose up -d

down:
	docker compose --profile ui down

logs:
	docker compose logs -f --tail=100

fetch:
	$(PYTHON) scripts/fetch_data.py --mode download --output-dir data/raw

fetch-synthetic:
	$(PYTHON) scripts/fetch_data.py --mode synthetic --output-dir data/raw --orders 250000

fixture:
	$(PYTHON) scripts/fetch_data.py --mode e2e-fixture --output-dir data/landing

ingest:
	$(VENV)/bin/ecommerce-ingest --batch-date $(BATCH_DATE) --load-method copy

verify-perf:
	$(PYTHON) scripts/verify_warehouse_perf.py --assert-pruning --assert-index-usage --output reports/benchmark_results.json

verify-e2e:
	$(PYTHON) scripts/verify_e2e_backfill.py

test:
	$(PYTEST) tests/ --ignore=tests/test_load.py -v --cov=ecommerce_pipeline --cov-report=term-missing --cov-fail-under=85

test-dags:
	$(PYTEST) tests/test_dags.py -v --no-cov

test-integration:
	$(PYTEST) tests/test_load.py -v --no-cov

lint:
	$(RUFF) check .

format-check:
	$(RUFF) format --check .

sql-lint:
	$(SQLFLUFF) lint dbt/models dbt/snapshots dbt/tests

dbt-parse:
	$(DBT) parse --project-dir dbt --profiles-dir dbt
