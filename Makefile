.PHONY: help doctor install hooks lint fmt typecheck test build up down ps logs mem clean \
	train-model e2e happy-path contract-live db-check

SHELL := /usr/bin/env bash
.SHELLFLAGS := -eu -o pipefail -c
export PATH := $(HOME)/.local/bin:$(PATH)

COMPOSE := docker compose
PROFILES ?= core
MEM_LABEL ?= idle-core
MEM_SAMPLES ?= 6
MEM_INTERVAL ?= 10
COUNT ?= 10000
RATE ?= 200

help:
	@echo "Tributary - make targets"
	@echo "  make doctor        Check prerequisites (tools, Docker, RAM, ports, Sentinel kind cluster)"
	@echo "  make install       Create .venv from uv.lock (uv sync --locked)"
	@echo "  make hooks         Install the git hooks (pre-commit checks + pre-push 'make lint test' gate)"
	@echo "  make lint          ruff check + ruff format --check + mypy (strict)"
	@echo "  make fmt           Auto-fix lint issues and format"
	@echo "  make test          Unit + in-process contract tests with coverage (fails under 80%)"
	@echo "  make build         Build the tributary:dev image"
	@echo "  make up            Build and start the stack (PROFILES=core) and wait until healthy"
	@echo "  make down          Stop every Tributary container (all profiles); keeps data"
	@echo "  make ps            Show Tributary containers and their health"
	@echo "  make logs          Follow logs (SERVICE=scorer to pick one)"
	@echo "  make mem           Measure container memory -> results/resources/ (MEM_LABEL=idle-core)"
	@echo "  make train-model   Retrain models/ (200,000 generated rows, seed 42)"
	@echo "  make e2e           End-to-end smoke test against the running stack (1,000 events)"
	@echo "  make happy-path    COUNT events through the running stack -> results/e2e/ (COUNT=10000)"
	@echo "  make contract-live Contract tests against the running model-service (localhost:8010)"
	@echo "  make db-check      Fail if the database schema differs from tributary.db.models"
	@echo "  make clean         Stop everything AND delete volumes (asks first)"

doctor:
	@bash scripts/doctor.sh

install:
	uv sync --locked

hooks: install
	uv run --locked pre-commit install

lint: install
	uv run --locked ruff check .
	uv run --locked ruff format --check .
	uv run --locked mypy

typecheck: install
	uv run --locked mypy

fmt: install
	uv run --locked ruff check --fix .
	uv run --locked ruff format .

test: install
	uv run --locked pytest --cov --cov-report=term-missing

build:
	$(COMPOSE) --profile core build

up:
	@bash scripts/guard_up.sh
	$(COMPOSE) $(foreach p,$(PROFILES),--profile $(p)) up -d --build --wait --wait-timeout 300
	@$(MAKE) --no-print-directory ps

down:
	$(COMPOSE) --profile '*' down

ps:
	@$(COMPOSE) --profile '*' ps -a --format 'table {{.Name}}\t{{.Status}}\t{{.Ports}}'

logs:
	$(COMPOSE) --profile '*' logs -f --tail 100 $(SERVICE)

mem: install
	uv run --locked python scripts/measure_memory.py --label $(MEM_LABEL) --samples $(MEM_SAMPLES) --interval $(MEM_INTERVAL)

train-model: install
	uv run --locked tributary model train --rows 200000 --seed 42 --out models

e2e: install
	uv run --locked pytest -m e2e tests/e2e -p no:cacheprovider

happy-path: install
	uv run --locked python scripts/happy_path.py --count $(COUNT) --rate $(RATE)

contract-live: install
	TRIBUTARY_CONTRACT_URL=http://localhost:8010 uv run --locked pytest tests/contract -m "" -p no:cacheprovider

db-check:
	$(COMPOSE) --profile core run --rm --no-deps migrate db check

clean:
	@read -r -p "This stops Tributary and DELETES its volumes (Kafka, Redis, Postgres data). Continue? [y/N] " answer; \
	if [[ "$$answer" == "y" || "$$answer" == "Y" ]]; then \
		$(COMPOSE) --profile '*' down -v; \
		rm -rf .pytest_cache .mypy_cache .ruff_cache .coverage htmlcov; \
	else \
		echo "Cancelled; nothing deleted."; \
	fi
