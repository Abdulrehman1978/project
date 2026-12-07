.PHONY: help doctor install hooks lint fmt typecheck test up down ps logs mem clean

SHELL := /usr/bin/env bash
.SHELLFLAGS := -eu -o pipefail -c
export PATH := $(HOME)/.local/bin:$(PATH)

COMPOSE := docker compose
PROFILES ?= core
MEM_LABEL ?= idle-core
MEM_SAMPLES ?= 6
MEM_INTERVAL ?= 10

help:
	@echo "Tributary - make targets"
	@echo "  make doctor     Check prerequisites (tools, Docker, RAM, ports, Sentinel kind cluster)"
	@echo "  make install    Create .venv from uv.lock (uv sync --locked)"
	@echo "  make hooks      Install the git hooks (pre-commit checks + pre-push 'make lint test' gate)"
	@echo "  make lint       ruff check + ruff format --check + mypy (strict)"
	@echo "  make fmt        Auto-fix lint issues and format"
	@echo "  make test       Unit tests with coverage (fails under 80%)"
	@echo "  make up         Start the stack (PROFILES=core by default) and wait until healthy"
	@echo "  make down       Stop every Tributary container (all profiles); keeps data"
	@echo "  make ps         Show Tributary containers and their health"
	@echo "  make logs       Follow logs (SERVICE=kafka to pick one)"
	@echo "  make mem        Measure container memory -> results/resources/ (MEM_LABEL=idle-core)"
	@echo "  make clean      Stop everything AND delete volumes (asks first)"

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

up:
	@bash scripts/guard_up.sh
	$(COMPOSE) $(foreach p,$(PROFILES),--profile $(p)) up -d --wait --wait-timeout 240
	@$(MAKE) --no-print-directory ps

down:
	$(COMPOSE) --profile '*' down

ps:
	@$(COMPOSE) --profile '*' ps --format 'table {{.Name}}\t{{.Status}}\t{{.Ports}}'

logs:
	$(COMPOSE) --profile '*' logs -f --tail 100 $(SERVICE)

mem: install
	uv run --locked python scripts/measure_memory.py --label $(MEM_LABEL) --samples $(MEM_SAMPLES) --interval $(MEM_INTERVAL)

clean:
	@read -r -p "This stops Tributary and DELETES its volumes (Kafka, Redis, Postgres data). Continue? [y/N] " answer; \
	if [[ "$$answer" == "y" || "$$answer" == "Y" ]]; then \
		$(COMPOSE) --profile '*' down -v; \
		rm -rf .pytest_cache .mypy_cache .ruff_cache .coverage htmlcov; \
	else \
		echo "Cancelled; nothing deleted."; \
	fi
