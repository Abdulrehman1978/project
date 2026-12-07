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

## 4. Runtime layout (Docker Compose)

| Profile | Services | Added in |
|---|---|---|
| `core` | kafka, schema-registry, redis, postgres | C0 |
| `core` | model-service, generator, validator, enricher, scorer, sink, label-sink | C1 (stages hardened C2–C3) |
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
| model-service (C1) | none published by default | `model-service:8000` |
| Planned | Grafana 3001, Prometheus 9091, Airflow 8080, Toxiproxy 8474, generator API 8100, metrics 8101–8109 | |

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
`git_dirty: true`). Idle numbers say nothing about load. Usage under traffic is measured in C1 and C6. The
remaining headroom (about 2 GiB) is for the model service and pipeline stages (C1).

### Safety rails
- `make up` refuses to start if Sentinel's kind cluster (`sentinel-control-plane`) is running, if Docker is not
  running, or if `.env` is missing (`scripts/guard_up.sh`).
- `make doctor` checks tools, Docker, the kind cluster, port clashes with other containers, RAM and line endings.
- Every container has `no-new-privileges`, a `mem_limit`, a healthcheck, capped JSON logs, and runs as a
  non-root user.
- `make clean` asks before deleting volumes.

## 5. Phase status
| Phase | Status |
|---|---|
| C0 Foundations | In review: scaffold, core infrastructure (idle 784.6 MiB peak), ADR-0001–0004, CI (lint/unit/gitleaks/compose) |
| C1–C7 | Not started |
| C8a (optional Sentinel back end) | Not started |
