# Tributary — Event-Driven Fraud Streaming Pipeline

> **Status: Phase C1 (happy path).** Generated transactions flow end to end through Kafka, the built-in model
> service and Postgres: 10,000 of 10,000 were stored once each and labelled
> (`results/e2e/happy-path-10000-20261207T124832Z.json`). Per-account features are still a **stub** (C3), and
> the reliability features (DLQ, retries, dedup, circuit breaker) come in C2–C3. See
> [`docs/KNOWN_LIMITATIONS.md`](docs/KNOWN_LIMITATIONS.md). No load-test numbers are claimed yet (C6).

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
make up                  # builds the image, starts the core profile, waits until every service is healthy
make e2e                 # 1,000 generated events -> Postgres, asserts 1,000 rows and 1,000 labels
make down                # stops everything, keeps data (make clean deletes volumes, and asks first)
```

More: `make lint test` (ruff, strict mypy, unit and contract tests), `make happy-path COUNT=10000` (writes
`results/e2e/`), `make contract-live` (contract tests against the running model service), `make mem` (memory into
`results/resources/`), `make train-model` (rebuild `models/`). `make help` lists every target.

Drive live traffic through the generator's control API:

```bash
curl -X POST localhost:8100/control -H 'content-type: application/json' -d '{"rate": 50}'
curl localhost:8100/status
docker compose exec postgres psql -U tributary -c 'select decision, count(*) from transactions group by 1'
```

## Resource rules
- The Tributary core must stay under **3 GB RAM** (measured, see `results/resources/`).
- Never run Tributary beside Sentinel's kind cluster. `make up` refuses to.
- Host ports avoid Sentinel's (5432, 5000, 8000, 9000, 9001): Postgres is on **5433**.
- Docker's virtual disk only grows, so after big image work run `docker builder prune`.

## Project layout
```
src/tributary/     common/ (settings, Kafka helpers, stage loop), generator/, validator/, enricher/,
                   scorer/ + scoring/, sink/, labels/, model_service/, db/ (tables + Alembic), cli.py
schemas/           Avro schemas (transaction, label, enriched, scored)
models/            trained baseline model + model_card.json (make train-model)
tests/             unit/, contract/ (model API), e2e/ (needs the running stack)
scripts/           doctor, make-up guard, memory measurement, happy-path run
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
