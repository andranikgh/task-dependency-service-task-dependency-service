PY ?= .venv/bin/python
COMPOSE ?= docker compose

.PHONY: install lint format type test test-int test-all cov up down

install:
	python3 -m venv .venv
	$(PY) -m pip install -U pip
	$(PY) -m pip install -c constraints.txt -e ".[dev]"

lint:
	$(PY) -m ruff check .
	$(PY) -m ruff format --check .

format:
	$(PY) -m ruff format .
	$(PY) -m ruff check --fix .

type:
	$(PY) -m mypy

test:            ## unit + property tests (no Docker needed)
	$(PY) -m pytest

test-int:        ## integration / e2e / failure-injection tests (needs Docker)
	$(PY) -m pytest -m integration

test-all:
	$(PY) -m pytest -m "not bench"

cov:
	$(PY) -m pytest -m "not bench" --cov --cov-report=term-missing

up:
	$(COMPOSE) up -d --wait
	$(COMPOSE) wait kafka-init  # topics exist once this exits 0

down:
	$(COMPOSE) down
