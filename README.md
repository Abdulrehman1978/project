# Tributary — Event-Driven Fraud Streaming Pipeline

> **Status: Phase C0 (foundations).** The infrastructure, tooling and design decisions are in place. The
> pipeline stages, model service and fault-injection suite are built in phases C1–C6. No performance numbers
> exist yet, and none are claimed.

A standalone Kafka pipeline that streams PaySim transactions, adds per-account features in Redis, scores them
through a pluggable model service, and proves with an automated fault-injection suite that it survives
duplicates, bad data, crashed consumers and a model outage. It ships its own model service. Optionally, it can
score with the [Sentinel](https://github.com/Abdulrehman1978/sentinel) platform's API instead (phase C8a).

```
generator ─▶ tx.raw ─▶ validator ─▶ tx.valid ─▶ enricher ─▶ tx.enriched ─▶ scorer ─▶ tx.scored ─▶ sink ─▶ Postgres
                         dedup            Redis features        model API + breaker        idempotent upsert
                   retry topics ─▶ DLQ ─▶ audited replay      Airflow + dbt marts ─▶ training export
```

Design: [`docs/design.md`](docs/design.md) · Decisions: [`docs/adr/`](docs/adr/) ·
Limitations: [`docs/KNOWN_LIMITATIONS.md`](docs/KNOWN_LIMITATIONS.md) · Specification: [`AGENTS.md`](AGENTS.md)

## Quick start (what works today)

Prerequisites: WSL2 (Ubuntu) or Linux, Docker Desktop with WSL integration, `make`, and
[`uv`](https://docs.astral.sh/uv/). Run everything inside WSL, in the repo folder.

```bash
cp .env.example .env     # then set TRIBUTARY_POSTGRES_PASSWORD
make doctor              # checks tools, Docker, RAM, ports, and that Sentinel's kind cluster is not running
make up                  # starts the core profile (Kafka, Schema Registry, Redis, Postgres) and waits for health
make lint test           # ruff + mypy (strict) + unit tests with an 80% coverage gate
make mem                 # measures container memory into results/resources/
make down                # stops everything, keeps data (make clean deletes volumes, and asks first)
```

`make help` lists every target.

## Resource rules
- The Tributary core must stay under **3 GB RAM** (measured, see `results/resources/`).
- Never run Tributary beside Sentinel's kind cluster. `make up` refuses to.
- Host ports avoid Sentinel's (5432, 5000, 8000, 9000, 9001): Postgres is on **5433**.
- Docker's virtual disk only grows, so after big image work run `docker builder prune`.

## Project layout
```
src/tributary/     Python package (common/ settings + resource measurement; stages arrive in C1+)
tests/unit/        unit tests
scripts/           doctor, make-up guard, memory measurement
docs/              design, ADRs, versions, limitations, model API contract, learning notes
results/           raw evidence only (every number in the docs comes from here)
```

## Working with Sentinel (optional)
The projects are **independent**: neither one's code, tests or CI needs the other. Tributary's model service
copies Sentinel's API ([`docs/SENTINEL_INTEGRATION.md`](docs/SENTINEL_INTEGRATION.md)), so switching back ends
is one setting (`TRIBUTARY_MODEL_URL`). That switch and a joint drift → retrain demo are phase C8a. They only
happen when both projects are finished.

## Timeline
C0 foundations → C1 happy path → C2 reliability core → C3 stateful features + resilient scoring → C4 Airflow +
dbt → C5 observability → C6 fault injection + load → C7 CI, docs, demo → optional C8a (Sentinel back end).
Acceptance criteria are in `AGENTS.md` §15.
