# Tributary design

Living design document. `AGENTS.md` is the specification; this file explains how the parts fit together and
records what exists in each phase. Decisions with trade-offs live in `docs/adr/`.

## 1. Goal
A standalone, event-driven fraud pipeline that proves reliability with evidence. Kafka carries PaySim-style
transactions through validation, deduplication, stateful per-account features, model scoring and an idempotent
Postgres sink. It survives duplicates, poison messages, crashed consumers and a model outage, and a
fault-injection suite asserts each of those claims.

## 2. Data flow

```
generator ─▶ tx.raw ─▶ validator ─▶ tx.valid ─▶ enricher ─▶ tx.enriched ─▶ scorer ─▶ tx.scored ─▶ sink ─▶ Postgres
                         │ dedup (Redis NX       │ features (Redis      │ micro-batch POST
                         │  + Postgres PK)       │  sorted sets)        │ TRIBUTARY_MODEL_URL /v1/predict:batch
                         ▼                       ▼                      ▼ breaker → rules fallback
                   tx.retry.5s ─▶ tx.retry.1m ─▶ tx.dlq ─▶ replay CLI (audited)
labels (delayed) ─▶ tx.labels ─▶ label-sink ─▶ Postgres
Postgres ─▶ dbt marts + data-quality tests (Airflow) ─▶ training export (Parquet + manifest)
```

The model API is Tributary's own `model-service` by default. Sentinel's inference API is an optional
drop-in replacement (phase C8a) because both use the same contract (`docs/SENTINEL_INTEGRATION.md` §1–2).

## 3. Key design rules (with ADRs)
| Rule | ADR |
|---|---|
| At-least-once delivery + idempotent writes keyed by `transaction_id` = effectively-once results | ADR-0001 |
| One service / consumer group per stage, connected by topics | ADR-0002 |
| Topics keyed by `nameOrig` for per-account ordering | ADR-0003 |
| Compose profiles added in the phase that fills them; model reached by URL; typed settings | ADR-0004 |
| Commit to `main` after review; pre-push hook runs `make lint test` | ADR-0005 |
| One Avro schema per topic (enriched/scored embed `Transaction`); only `tributary init` registers | ADR-0006 |
| Built-in model service: Sentinel's API, deterministic HistGradientBoosting model, own rate limiter | ADR-0007 |
| One image for all Python services, non-root, read-only filesystem | ADR-0008 |

### How a stage works (C1)
Every stage is the same loop (`tributary.common.stage.Stage`):
1. Consume up to N messages, or whatever arrives within 200 ms.
2. `handle()` processes them and makes the output durable: produced and acknowledged (`acks=all`, idempotent
   producer), or committed to Postgres.
3. Then commit the offsets.

A crash before step 3 means the batch is processed again (ADR-0001). The scorer sends each batch (≤ 100) as one
`POST /v1/predict:batch`. The sink inserts with `ON CONFLICT (transaction_id) DO NOTHING ... RETURNING` and counts
duplicates. The label sink upserts, and the newest `labelled_at` wins.

### The generator (C1)
`tributary.generator` combines:
- **Sentinel's PaySim logic**, unchanged in `paysim.py` and tested equal to the reference.
- **An account pool**: 5,000 accounts with Zipf(0.8) activity and balances that persist between transactions.
- **A simulated clock**: starts 30 days back, never ahead of real time, and `step` is derived from event time.
- **Three fraud scenarios**: ATO drain, card testing and velocity spike.
- **Delayed labels** on `tx.labels`.

Mix on the 200,000 training events in `models/model_card.json` (seed 42): fraud is 4.6% of events. PaySim drains
are 6,822 events (3.4%), and the scenarios are 362 ATO, 1,077 card-testing and 947 velocity-spike events (1.2%
together). `tests/unit/test_generator.py` checks that the busiest account makes 2–6% of picks (Zipf 0.8). In serve
mode the generator is controlled through `localhost:8100` (`/status`, `/control`, `/drift`).

## 4. Runtime layout (Docker Compose)

| Profile | Services | Added in |
|---|---|---|
| `core` | kafka, schema-registry, redis, postgres | C0 |
| `core` | init (topics + schemas, one-shot), migrate (Alembic, one-shot), model-service, generator, validator, enricher, scorer, sink, label-sink | C1 (stages hardened C2–C3) |
| `batch` | airflow (LocalExecutor, `parallelism=1`) | C4 |
| `obs` | prometheus, grafana, kafka/redis/postgres exporters | C5 |
| `faults` | toxiproxy | C6 |

### Ports (host side)
Chosen to avoid Sentinel's compose (5432, 5000, 8000, 9000, 9001), so both can run together in C8a.

| Service | Host port | In-network address |
|---|---|---|
| Kafka | 29092 | `kafka:9092` |
| Schema Registry | 8081 | `schema-registry:8081` |
| Redis | 6379 | `redis:6379` |
| Postgres | 5433 | `postgres:5432` |
| model-service | 127.0.0.1:8010 (for contract tests) | `model-service:8000` |
| generator control API | 127.0.0.1:8100 | `generator:8100` |
| Planned | Grafana 3001, Prometheus 9091, Airflow 8080, Toxiproxy 8474, metrics 8101–8109 | |

### Memory
Budget: **Tributary core ≤ 3 GB** (decimal GB, the stricter reading), measured with `make mem` into
`results/resources/`. Per-container limits in C0:

| Container | `mem_limit` | Notes |
|---|---|---|
| kafka | 1 GiB | JVM heap fixed at 512 MB; the healthcheck probe JVM is capped at 64 MB |
| schema-registry | 512 MiB | JVM heap 256 MB |
| redis | 256 MiB | `maxmemory 192mb`, `noeviction`, AOF |
| postgres | 512 MiB | defaults (`shared_buffers` 128 MB) |

The limits add up to 2,304 MiB, but limits are ceilings, not usage.

**Measured idle usage (C0)**, from `results/resources/idle-core-20261207T114539Z.json` (`make mem`, 6 samples
10 s apart, about 5 minutes after start-up, no traffic, no topics; AMD Ryzen 5 7530U, WSL2 with 4 vCPUs and
about 9.7 GiB visible):

| Container | Mean | Peak |
|---|---|---|
| kafka | 419.6 MiB | 423.7 MiB |
| schema-registry | 322.6 MiB | 323.2 MiB |
| postgres | 33.4 MiB | 33.5 MiB |
| redis | 4.4 MiB | 4.4 MiB |
| **total** | **780.0 MiB** | **784.6 MiB** (budget 2,861 MiB = 3 GB) |

The run was taken at commit `02cd7ea` plus the uncommitted Schema Registry health-check fix (the file records
`git_dirty: true`). Idle numbers say nothing about load.

**Measured under load (C1)**, from `results/resources/load-core-c1-10k-200ps-20261207T124548Z.json`. This is the
full `core` profile (11 running containers), sampled 6 times, 8 s apart, during a 10,000-event run at 200
events/s on the same machine:

| Container | Mean | Peak | `mem_limit` |
|---|---|---|---|
| kafka | 537.4 MiB | 618.4 MiB | 1 GiB |
| schema-registry | 291.6 MiB | 294.4 MiB | 512 MiB |
| model-service | 148.0 MiB | 156.0 MiB | 384 MiB |
| sink | 63.8 MiB | 68.0 MiB | 192 MiB |
| label-sink | 59.5 MiB | 60.0 MiB | 192 MiB |
| scorer | 57.5 MiB | 58.0 MiB | 192 MiB |
| generator (idle control API) | 56.1 MiB | 56.1 MiB | 192 MiB |
| enricher | 52.5 MiB | 53.4 MiB | 192 MiB |
| validator | 51.9 MiB | 52.4 MiB | 192 MiB |
| postgres | 41.4 MiB | 45.6 MiB | 512 MiB |
| redis | 8.5 MiB | 8.7 MiB | 256 MiB |
| **total** | **1,368.3 MiB** | **1,457.9 MiB** | budget 2,861 MiB (3 GB) |

That run was taken on the uncommitted C1 working tree (`git_dirty: true`, base commit `5df16a8`). Changes made
after it only affect log levels, docs and a model-card field. The load generator itself ran on the host, outside
the containers.

### Safety rails
- `make up` refuses to start if Sentinel's kind cluster (`sentinel-control-plane`) is running, if Docker is not
  running, or if `.env` is missing (`scripts/guard_up.sh`).
- `make doctor` checks tools, Docker, the kind cluster, port clashes with other containers, RAM and line endings.
- Every container has `no-new-privileges`, a `mem_limit`, a healthcheck, capped JSON logs, and runs as a
  non-root user. Tributary's own containers also have a read-only root filesystem.
- Pipeline stages write a heartbeat file every loop, and their healthcheck fails if it is more than 60 s old.
- `make clean` asks before deleting volumes.

## 5. Phase status
| Phase | Status |
|---|---|
| C0 Foundations | Done (PR #1): scaffold, core infrastructure, ADR-0001–0004, CI |
| C1 Happy path | Done: generator, model service, five stages, migrations, contract and e2e tests, ADR-0005–0008 |
| C2–C7 | Not started |
| C8a (optional Sentinel back end) | Not started |
