.PHONY: install fetch fetch-synthetic run test test-integration lint up down images

install:
	uv venv .venv && uv pip install --python .venv/bin/python -e ".[dev]"

fetch:
	.venv/bin/python scripts/fetch_data.py --source olist --output-dir data/raw

fetch-synthetic:
	.venv/bin/python scripts/fetch_data.py --source synthetic --output-dir data/raw --orders 250000

run:
	.venv/bin/ecommerce-etl --load-method copy

test:
	.venv/bin/pytest tests/ --ignore=tests/test_load.py -v --cov=ecommerce_pipeline --cov-report=term-missing --cov-fail-under=85

test-integration:
	.venv/bin/pytest tests/test_load.py -v

lint:
	.venv/bin/ruff check .

images:
	.venv/bin/python -m ecommerce_pipeline.make_images

up:
	docker compose up -d postgres

down:
	docker compose down
