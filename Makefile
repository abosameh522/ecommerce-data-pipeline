.PHONY: install fetch test lint up down

install:
	uv venv .venv && uv pip install --python .venv/bin/python -r requirements.txt pytest pytest-cov ruff

fetch:
	.venv/bin/python scripts/fetch_data.py --output-dir data/raw --orders 100000

test:
	.venv/bin/pytest -v tests/test_pipeline.py tests/test_load_unit.py

lint:
	.venv/bin/ruff check src scripts tests

up:
	docker compose up -d

down:
	docker compose down
