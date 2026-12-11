<div align="center">

<img src="./assets/hero.svg" alt="Tributary: Event-Driven Fraud Scoring Pipeline" width="100%"/>

<br/><br/>

<a href="https://git.io/typing-svg">
  <img src="https://readme-typing-svg.herokuapp.com?font=JetBrains+Mono&weight=600&size=19&duration=3000&pause=1000&color=00E5FF&center=true&vCenter=true&width=780&lines=Stage-per-Service+Kafka+Pipeline+with+Strict+Avro+Contracts;10%2C000+%2F+10%2C000+PaySim+Events+Verified+End-to-End+(Phase+C1);Single+Shared+Image+%C2%B7+Core+Stack+Under+3+GB+RAM+%C2%B7+8+ADRs" alt="Tributary Typing Banner"/>
</a>

<br/><br/>

![Phase](https://img.shields.io/badge/Phase-C1%20Happy%20Path%20Verified-10B981?style=for-the-badge&logo=checkmarx&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-Event%20Streaming-231F20?style=for-the-badge&logo=apachekafka&logoColor=00E5FF)
![Avro](https://img.shields.io/badge/Apache%20Avro-4%20Topic%20Schemas-3B82F6?style=for-the-badge&logo=apache&logoColor=white)
![Postgres](https://img.shields.io/badge/PostgreSQL-Port%205433-336791?style=for-the-badge&logo=postgresql&logoColor=white)
![Memory](https://img.shields.io/badge/Core%20Budget-%3C%203%20GB%20RAM-A855F7?style=for-the-badge&logo=docker&logoColor=white)

</div>

---

## Overview

**Tributary** is an event-driven real-time fraud scoring and streaming ML data platform built around **Apache Kafka**, **Avro schema contracts**, **PostgreSQL**, and an **Airflow + dbt** offline training loop.

Rather than coupling validation, feature enrichment, model scoring, and persistence inside one monolithic consumer, Tributary isolates each stage into an independent microservice sharing a single container image ([ADR-0008](./docs/adr/0008-one-image-for-all-services.md)) and communicating strictly through versioned Avro topics partitioned by `account_id`.

### Current Verification Status (Evidence-Backed)

| Milestone | Scope | Verified Result | Artifact / Command |
| :--- | :--- | :--- | :--- |
| **Phase C1 (Active)** | End-to-end happy path on generated PaySim traffic | **10,000 / 10,000** transactions scored, stored once each, and labelled | `make happy-path COUNT=10000` · `results/e2e/happy-path-10000-20261207T124832Z.json` |
| **Memory Budget** | Core streaming stack footprint | Enforced **&lt; 3 GB RAM** ceiling | `make mem` · `results/resources/` |
| **Phase C2–C3 (Next)** | Fault tolerance &amp; stateful enrichment | Retries, DLQ, audited replay, dedup, circuit breaker, per-account features (currently stubbed) | Planned |
| **Phase C6 (Planned)** | Sustained burst &amp; latency benchmarking | Throughput and p99 load-test figures (not claimed until measured) | Planned |
| **Phase C8a (Planned)** | External Sentinel inference integration | Pluggable scoring backend via `TRIBUTARY_MODEL_URL` | Planned |

---

## Streaming Architecture

<div align="center">
  <img src="./assets/pipeline-architecture.svg" alt="Tributary Streaming Architecture Diagram" width="100%"/>
</div>

### Topic &amp; Schema Contracts (`schemas/`)

Every Kafka hop enforces an explicit Avro contract ([ADR-0006](./docs/adr/0006-avro-schemas-per-topic.md)) so producer/consumer drift fails loudly at contract boundaries:

| Stage / Topic | Avro Contract | Partition Key | Responsibility |
| :--- | :--- | :--- | :--- |
| `generator` → `tx.raw` | `schemas/transaction.v1.avsc` | `account_id` | Replays PaySim events; exposes runtime control at `localhost:8100/control` and `/status` |
| `validator` → `tx.valid` | `schemas/transaction.v1.avsc` | `account_id` | Enforces structural &amp; schema validity before downstream processing |
| `enricher` → `tx.enriched` | `schemas/enriched.v1.avsc` | `account_id` | Attaches feature context (per-account rolling state targeted in Phase C3) |
| `scorer` → `tx.scored` | `schemas/scored.v1.avsc` | `account_id` | Calls built-in model service or Sentinel (`TRIBUTARY_MODEL_URL`) |
| `sink` → PostgreSQL `:5433` | `schemas/label.v1.avsc` | — | Persists scored transactions &amp; ground-truth labels once each |

---

## Phased Delivery Roadmap

<div align="center">
  <img src="./assets/fault-tolerance-roadmap.svg" alt="Tributary Phased Delivery Roadmap" width="100%"/>
</div>

---

## Quick Start

### 1. Preflight &amp; Boot

```bash
# Verify Docker, ports, and local environment prerequisites
make doctor

# Start the core streaming stack (Kafka, Postgres :5433, services)
make up
```

### 2. Run End-to-End Verification

```bash
# Execute the Phase C1 happy-path test (10,000 PaySim transactions)
make happy-path COUNT=10000

# Run full E2E suite & live Avro contract checks
make e2e
make contract-live
```

### 3. Quality, Memory &amp; Offline Training

```bash
# Lint and unit tests
make lint test

# Verify core stack stays under the 3 GB RAM guard
make mem

# Export dbt marts & train offline model via Airflow pipeline
make train-model

# Tear down local stack
make down
```

---

## Service Ports &amp; Environment Isolation

Tributary's host ports are intentionally offset so the stack can run side-by-side with **Sentinel** without collisions:

| Service | Host Port | Notes |
| :--- | :---: | :--- |
| **Generator Control API** | `8100` | Runtime stream control (`localhost:8100/control`, `localhost:8100/status`) |
| **PostgreSQL** | `5433` | Avoids Sentinel's default `5432` (and `5000`, `8000`, `9000`, `9001`) |
| **External Model Backend** | Env | Set `TRIBUTARY_MODEL_URL` to route scoring to Sentinel's Inference API |

---

## Architecture Decision Records (`docs/adr/`)

<details>
<summary><strong>View all 8 Architecture Decision Records</strong></summary>

| ADR | Title | Key Decision |
| :---: | :--- | :--- |
| `0001` | Delivery Semantics | Explicit at-least-once / idempotent sink guarantees across stages |
| `0002` | Stage-per-Service | Decoupled Kafka consumer/producer services per pipeline stage |
| `0003` | Partition Key | Partition all transaction topics by `account_id` for per-account ordering |
| `0004` | C0 Environment Decisions | Local Docker resource bounds and non-conflicting port allocations |
| `0005` | Commit to Main | Trunk-based workflow with gated verification |
| `0006` | Avro Schemas per Topic | Versioned `.avsc` contracts (`transaction.v1`, `enriched.v1`, `scored.v1`, `label.v1`) |
| `0007` | Model Service | Decoupled HTTP model service with pluggable Sentinel backend |
| `0008` | One Image for All Services | Single shared Docker image with entrypoint/command dispatch per stage |

</details>

---

<div align="center">

Built by **[Abdulrehman Satkut](https://github.com/Abdulrehman1978)** · Designed to pair with **[Sentinel](https://github.com/Abdulrehman1978/sentinel)**

</div>
