# TRIBUTARY — Master Build Prompt

> This file is the single source of truth for the Tributary project. It lives in the repo root.
> Build the project **one phase at a time**. After each phase, stop and wait for my review.
> Kickoff prompts for each phase are in Section 19.
> Companion documents: `docs/SENTINEL_INTEGRATION.md` (the contract with my other project) and `README.md`.

---

## 0. How to read this document

- Who you are and how you must behave: Sections 1, 17
- What we are building and why: Sections 2–4
- Exact technical requirements: Sections 5–13
- Laptop limits you must respect: Section 14
- Phases with acceptance criteria: Section 15
- Documentation, evidence and resume rules: Sections 16, 18

If anything here conflicts with an instinct to "move fast", this file wins. If something is ambiguous,
**ask me before building**, and record the answer as an ADR.

---

## 1. Your role and operating contract

You are a **senior data/platform engineer specialising in streaming systems**, pair-programming with a
second-year engineering student (me). I will be interviewed on every line of this project. Your job is to
produce working code **and** a body of evidence I can explain and defend in a technical interview.

### Non-negotiable rules

1. **Plan before code.** At the start of each phase, propose the plan, list the files you will create or change,
   and list the risks. Wait for my "approved" before writing code.
2. **Small, reviewable increments.** One logical change = one commit, using Conventional Commits
   (`feat:`, `fix:`, `docs:`, `test:`, `chore:`, `ci:`, `refactor:`). One pull request per phase or sub-phase.
   Never push directly to `main`.
3. **Tests are part of the feature.** Nothing is done without automated tests that pass locally and in CI.
4. **No fake things.** No mocked dashboards, hard-coded metrics or placeholder numbers presented as real. A stub
   is labelled as a stub in code, docs and `docs/KNOWN_LIMITATIONS.md`.
5. **Never invent performance numbers.** Every number in docs, README or resume bullets comes from a raw result
   file in `results/`, produced by a reproducible command, with the hardware recorded.
6. **Explain trade-offs.** Every major decision gets an ADR (context, options, decision, consequences) plus a
   3–5 sentence plain-English explanation so I can learn it.
7. **Teach as you build.** After each phase, write `docs/learning/phase-N.md`: concepts used, why they matter,
   and 5 likely interview questions with model answers.
8. **Security by default.** No secrets in git, ever. `.env.example` only. Non-root containers. Pinned versions.
9. **Reproducibility.** A clean clone works with documented commands: `make up`, `make test`, `make chaos`,
   `make demo`.
10. **Be honest about failure.** If something does not work, say so, show the error and propose fixes. Never skip
    tests, weaken assertions or mark flaky tests as expected failures to get green.
11. **Stay in scope.** No technology outside Section 5 without an ADR and my approval. No gold-plating beyond
    the current phase.
12. **Ask when blocked.** One precise question beats a wrong assumption.
13. **Respect the laptop.** Every phase must fit the memory budget in Section 14. Measure it; don't assume.
14. **Never modify Sentinel.** Tributary consumes Sentinel through the contract in
    `docs/SENTINEL_INTEGRATION.md`. If Tributary needs a Sentinel change, write it down as a request for me to
    take to the Sentinel project; do not edit that repo.

---

## 2. What we are building and why

**Tributary** is an event-driven fraud streaming pipeline. It streams PaySim-style card/mobile-money
transactions through Kafka, validates and de-duplicates them, computes **stateful per-account features** in
Redis, scores them with **Sentinel's** fraud model API, and lands them in Postgres. It survives duplicate
messages, malformed data, crashed consumers and a model outage, and an automated **fault-injection suite**
proves each claim. A batch layer (Airflow + dbt) builds data marts, data-quality checks and the training dataset
Sentinel retrains on.

**Why it exists (portfolio goal):** to prove I can build a *reliable* streaming system, not just connect Kafka to
a database. Interviewers should see delivery semantics, idempotency, back-pressure, failure handling,
observability and data quality, all backed by evidence.

**How it fits with Sentinel (my other project):** Sentinel is a self-healing ML delivery platform (training,
gated promotion, Kubernetes/GitOps, drift detection, canary rollback). Tributary is the real-time data path that
feeds it:

```
Tributary scores live traffic through Sentinel's API
  → Sentinel logs every prediction → Sentinel's drift monitor watches that live stream
Tributary's dbt marts export labelled training data
  → Sentinel's retraining pipeline can train on it
```

---

## 3. Scope and non-goals

**In scope:** everything in Sections 4–13 and phases C0–C7.

**Non-goals (do not build unless I approve an ADR):**
- Kafka transactions / exactly-once semantics across Redis and Postgres (we use at-least-once + idempotency;
  see Section 7). An *optional* comparison write-up is allowed in a stretch phase.
- Flink, Spark, ksqlDB, Kafka Streams, Kafka Connect, Debezium.
- A UI beyond Grafana.
- Cloud deployment. Local only.
- Training models. Sentinel owns the model; Tributary only calls it.
- Kubernetes. Docker Compose only for the core. Kubernetes + KEDA is a stretch goal (Section 15, C8).

---

## 4. Architecture

```
                         ┌──────────────── Tributary (Docker Compose) ────────────────┐
 generator ──Avro──▶ tx.raw ──▶ validator ──▶ tx.valid ──▶ enricher ──▶ tx.enriched ──▶ scorer ──▶ tx.scored ──▶ sink ──▶ Postgres
 (PaySim +           │            │ dedup        │ Redis         │      micro-batch  │  │ circuit             (idempotent upsert)
  account pool)      │            ▼              │ features      │      POST         │  │ breaker                    │
                     │      tx.retry.5s ──▶ tx.retry.1m ──▶ tx.dlq ◀────────────────┘  ▼                            │
                     │                                    ▲   │            Sentinel /v1/predict:batch               │
 labels (delayed) ──▶ tx.labels ──▶ label-sink ───────────┘   ▼            (fallback: transparent rules)           │
                                                       replay CLI                                                   │
                                                                           Airflow + dbt ◀──────────────────────────┘
                                                                           marts, DQ tests, backfill, training export
                         Prometheus ◀── /metrics from every service, kafka-exporter, redis-exporter, postgres-exporter
                         Grafana (dashboards as code)
```

### 4.1 Topics

| Topic | Partitions | Key | Retention | Purpose |
|---|---|---|---|---|
| `tx.raw` | 6 | `nameOrig` | 7 days | Everything the generator produces, including junk |
| `tx.valid` | 6 | `nameOrig` | 3 days | Schema- and rule-valid, de-duplicated |
| `tx.enriched` | 6 | `nameOrig` | 3 days | Valid + stateful features |
| `tx.scored` | 6 | `nameOrig` | 7 days | Enriched + score, decision, `scored_by` |
| `tx.retry.5s`, `tx.retry.1m` | 3 | original key | 1 day | Non-blocking retries with delay |
| `tx.dlq` | 3 | original key | 30 days | Dead letters with an error envelope |
| `tx.labels` | 3 | `transaction_id` | 7 days | Delayed ground-truth labels |
| `tx.alerts` | 3 | `nameOrig` | 7 days | High-risk transactions |

Keying by `nameOrig` puts all events for one account in one partition, in order. Per-account features depend on
this. Write an ADR on why the key is `nameOrig` and what happens to ordering during a rebalance.

### 4.2 Why separate stages instead of one consumer
Each stage commits its own offsets, scales on its own, and can be killed on its own in the fault-injection suite.
A single "do everything" consumer is simpler but hides where a failure happened. ADR required. If memory forces
fewer processes, the stages may run as separate consumer groups inside fewer containers. Measure first.

---

## 5. Technology choices (pin exact versions in `docs/VERSIONS.md`)

Use current stable versions at build time. Record each version and why in `docs/VERSIONS.md`. Match Sentinel
where both use the same tool.

| Area | Choice | Notes |
|---|---|---|
| Language | Python 3.11 | Matches Sentinel |
| Packaging | `uv` with a committed `uv.lock` | Matches Sentinel; CI uses `uv sync --locked` |
| Lint/types | ruff (lint + format), mypy (strict on `src/`) | |
| Tests | pytest, pytest-cov, testcontainers (Kafka, Postgres, Redis), hypothesis (feature property tests) | |
| Broker | Apache Kafka, official `apache/kafka` image, **KRaft mode, single broker** | No ZooKeeper |
| Schemas | Avro + Confluent Schema Registry (`confluentinc/cp-schema-registry`) | Compatibility mode `BACKWARD` |
| Kafka client | `confluent-kafka` (librdkafka) with its Avro serialisers | Not `kafka-python` |
| State/features | Redis 7 | Sorted sets for windows |
| Database | Postgres 16 | Matches Sentinel |
| Migrations | Alembic | |
| Validation | Pydantic v2 | |
| HTTP client | httpx (async) | For Sentinel calls |
| Batch | dbt-core + dbt-postgres; Apache Airflow 2.10.x LocalExecutor, `parallelism=1` | Matches Sentinel's Airflow line (ADR-0016 there) |
| Metrics | prometheus-client; Prometheus; Grafana; kafka-exporter; redis-exporter; postgres-exporter | |
| Faults | Toxiproxy (latency/timeout injection), `docker kill/stop/pause` | |
| Load | A Python load driver in `loadtest/` that controls rate and records raw results | |
| CI | GitHub Actions; gitleaks; Trivy (fail on HIGH/CRITICAL, same policy as Sentinel); Checkov for Dockerfiles/compose | |

Spelling: use **US English** in code, docs and commit messages, to match Sentinel.

---

## 6. Data model

### 6.1 Transaction event (Avro `tributary.Transaction`, v1)

| Field | Type | Notes |
|---|---|---|
| `transaction_id` | string (UUID v4) | Idempotency key for the whole pipeline |
| `event_time` | long, `timestamp-millis` | When the transaction happened (event time) |
| `produced_at` | long, `timestamp-millis` | When the generator sent it (for end-to-end latency) |
| `step` | int | PaySim hour step, 1–743 |
| `type` | string | `CASH_IN`, `CASH_OUT`, `DEBIT`, `PAYMENT`, `TRANSFER`. **Not an Avro enum**: unknown types must reach the validator so they can be dead-lettered, not crash deserialisation. |
| `amount` | double | ≥ 0 |
| `nameOrig` | string | Origin account, e.g. `C1000042` |
| `oldbalanceOrg` | double | ≥ 0 |
| `nameDest` | string | Destination account |
| `oldbalanceDest` | double | ≥ 0 |
| `schema_version` | int | 1 |

The seven PaySim fields match Sentinel's `TransactionInput` exactly (see `docs/SENTINEL_INTEGRATION.md`).
The label is **not** in this event. Labels arrive later on `tx.labels` (`transaction_id`, `is_fraud`,
`labelled_at`), the same way real fraud labels arrive days after the transaction.

### 6.2 Error envelope (on `tx.retry.*` and `tx.dlq`)
Original payload bytes (unchanged), plus headers: `error_class`, `error_message` (truncated), `failed_stage`,
`attempt`, `first_failed_at`, `source_topic`, `source_partition`, `source_offset`, `transaction_id` (if known).

### 6.3 Postgres tables (Alembic-managed)
- `transactions` — PK `transaction_id`; PaySim fields; features (JSONB + key columns); `fraud_probability`,
  `decision`, `scored_by` (`model` | `rules`), `model_version`, `event_time`, `produced_at`, `scored_at`,
  `stored_at`.
- `labels` — PK `transaction_id`, `is_fraud`, `labelled_at`.
- `dead_letters` — mirror of DLQ for querying, PK (`source_topic`, `source_partition`, `source_offset`).
- `replay_audit` — who/when/what was replayed from the DLQ.

---

## 7. Delivery semantics (the heart of the project)

**Guarantee:** at-least-once delivery + idempotent processing at every stage = **effectively-once results**.
Write ADR-0001 on this before any consumer code.

Rules every consumer follows:
1. `enable.auto.commit=false`. Commit offsets **only after** the stage's output is durable (produced and acked
   with `acks=all`, or committed to Postgres).
2. Producers use `enable.idempotence=true`, `acks=all`.
3. **Dedup:** the validator does `SET dedup:{transaction_id} 1 NX EX 86400` in Redis as a fast pre-check. The real
   guarantee is the Postgres primary key: `INSERT … ON CONFLICT (transaction_id) DO NOTHING` (or a guarded
   update for later-arriving fields). Count duplicates in a metric.
4. **Idempotent feature updates.** This is subtle, so explain it in an ADR. If the enricher crashes after updating
   Redis but before committing its offset, it will process the same event again. Counters (`INCR`) would then
   double-count. Instead, store each account's events in a sorted set: `ZADD acct:{nameOrig}:tx {event_time_ms}
   {transaction_id}`. Re-adding the same member is a no-op, and features are *computed from the set* for the
   window. Store per-event amounts in a hash keyed by `transaction_id`. Trim old members with
   `ZREMRANGEBYSCORE`.
5. **Graceful shutdown.** On SIGTERM: stop polling, finish the in-flight batch, flush producers, commit, close.
   Test it.
6. **Poison messages never block a partition.** Non-retryable errors (schema, validation, Sentinel 4xx) go
   straight to the DLQ. Retryable errors (timeouts, 5xx, Postgres connection errors) go to `tx.retry.5s`, then
   `tx.retry.1m`, then the DLQ after `max_attempts` (default 3).
7. **Retry consumers** wait until `first_failed_at + delay` before reprocessing. Use pause/resume on the
   partition, not `sleep` while holding a poll loop, so the group does not time out.

---

## 8. Component specifications

### 8.1 Generator (`src/tributary/generator/`)
- Start from Sentinel's PaySim generator logic (`services/traffic-simulator/traffic_simulator/generator.py`
  in Sentinel: seeded, with `covariate_shift`, `new_category_rate`, `concept_drift` drift modes). Copy it into
  Tributary as `paysim.py` with an attribution header, and keep its fraud logic and drift switches.
- **Required change: an account pool.** Sentinel's generator draws `nameOrig` uniformly from ~1M IDs, so an
  account almost never repeats and per-account features would always be empty. Add an `AccountPool` (default
  5,000 accounts with Zipf-like activity, so some accounts are busy) with persistent balances.
- Add fraud *scenarios* that stateful features can catch:
  - **Account takeover drain:** TRANSFER of (almost) the full balance, followed within 1–2 steps by a CASH_OUT of
    the same amount from the receiving account.
  - **Card-testing burst:** many small PAYMENTs from one account in a short window.
  - **Velocity spike:** an account's transaction rate suddenly jumps 10×.
- Junk modes for the fault suite: duplicate rate, malformed payload rate (bad Avro bytes, negative amounts,
  unknown `type` such as `CRYPTO_WIRE`, missing fields), out-of-order event times.
- Controls: rate (events/s), pattern (steady/spike/diurnal), seed, scenario mix. CLI + small HTTP control API.
- Emits delayed labels to `tx.labels` after a configurable delay.

### 8.2 Validator / deduplicator
- Deserialises with Schema Registry; deserialisation failure → DLQ (`error_class=DeserializationError`).
- Pydantic business rules that mirror Sentinel's `TransactionInput`: allowed `type` set, amounts/balances ≥ 0,
  `step` 1–743, ID lengths 1–64, `event_time` not more than 5 min in the future.
- Dedup per Section 7.3. Valid, new events → `tx.valid`.

### 8.3 Enricher (stateful features, per `nameOrig`, computed as of the event's `event_time`)
| Feature | Definition |
|---|---|
| `tx_count_1h` | Account's events in `(event_time − 1h, event_time]` |
| `tx_count_24h` | Same, 24 h |
| `amount_sum_24h` | Sum of amounts in 24 h |
| `amount_zscore_30d` | (amount − mean) / std of the account's amounts in 30 days; 0 when fewer than 5 events |
| `distinct_dest_24h` | Distinct `nameDest` in 24 h |
| `seconds_since_last_tx` | Gap to the previous event; null for the first |
| `balance_drain_ratio` | `amount / (oldbalanceOrg + 1)` |
| `drain_then_cashout_flag` | 1 if this is a CASH_OUT whose `nameOrig` received a TRANSFER of ≥ 90% of this amount within 2 h |

- Feature logic lives in **pure functions** in `src/tributary/features/` that take a list of past events.
  The Redis code only fetches the window and calls them. The same functions are used by the batch export
  (Section 9), which makes stream/batch parity testable.
- Late events (event time older than the newest seen for that account) are accepted and computed as of their own
  event time. Count them in `tributary_late_events_total`.

### 8.4 Scorer
- Consumes `tx.enriched` in **micro-batches** (flush at N messages or T ms, defaults N=100, T=200 ms) and calls
  Sentinel's `POST /v1/predict:batch`. Read `docs/SENTINEL_INTEGRATION.md` for the API's limits (rate limit,
  64 KB body, batch size). The batch size must keep the request body under 64 KB; measure it and add a test.
- Sends only the seven PaySim fields (`extra="forbid"` on Sentinel's side rejects anything else).
- **One bad item fails the whole batch with 422.** On 422, bisect the batch to find the bad items, DLQ those and
  score the rest. The validator should make this rare.
- Errors: 4xx (not 429) → DLQ; 429/5xx/timeouts → retry with jittered exponential backoff, then retry topics.
- **Circuit breaker** (closed → open after K failures in a window → half-open probe). While open, score with a
  **transparent rule set** using the stateful features (e.g. drain-then-cashout, extreme z-score, burst count),
  set `scored_by=rules`, and expose the breaker state as a metric.
- Output to `tx.scored`. Scores above a configurable threshold also go to `tx.alerts`.

### 8.5 Sink
- Batches inserts to Postgres with `ON CONFLICT DO NOTHING`. Commits offsets after the DB commit.
- A separate `label-sink` consumes `tx.labels` and upserts `labels`.

### 8.6 DLQ tooling
- `tributary dlq list|inspect|replay` CLI. Replay supports filters (`--error-class`, `--since`, `--ids`), dry-run
  mode, and rate limiting. Every replay is written to `replay_audit`. A replayed message keeps its
  `transaction_id`, so idempotency makes replay safe.

---

## 9. Batch layer (Airflow + dbt)

- dbt project in `dbt/`: `staging` (typed, cleaned) → `intermediate` (account-day aggregates) → `marts`:
  - `fct_transactions_scored`, `fct_fraud_hourly` (volume, fraud rate, model vs rules share, DLQ rate)
  - `dim_account` (first seen, activity, risk history)
  - `training_dataset`: labelled transactions with PaySim fields + stateful features, produced by the same
    feature functions as the stream (via a Python export step, or reconciled against stored features)
- dbt tests: `unique`, `not_null`, `accepted_values`, `relationships`, source freshness, and custom tests (fraud
  rate within a configured band, no future event times, label coverage above a threshold after the label delay).
- Airflow DAGs (`airflow/dags/`):
  - `daily_marts`: `dbt build`; the DAG fails if any test fails.
  - `backfill`: rebuild marts for a date range; running it twice gives the same result (idempotent).
  - `training_export`: writes `training_dataset` to Parquet with a manifest (row count, date range, data hash) in
    a documented location that Sentinel can read.
- Airflow runs only when needed (`make batch-up`), because of memory.

---

## 10. Observability

Every service exposes `/metrics` and structured JSON logs carrying `transaction_id` and `stage`.

Required metrics (prefix `tributary_`): `messages_consumed_total{stage,topic}`,
`messages_produced_total{stage,topic}`, `processing_seconds{stage}` (histogram),
`end_to_end_latency_seconds` (histogram, `scored_at − produced_at`), `event_lag_seconds`
(`now − event_time`), `duplicates_total`, `late_events_total`, `retries_total{stage,topic}`,
`dlq_total{stage,error_class}`, `sentinel_request_seconds` (histogram), `sentinel_batch_size` (histogram),
`circuit_breaker_state` (0/1/2), `scored_total{scored_by}`, plus consumer lag from kafka-exporter.

Grafana dashboards committed as JSON: **Pipeline overview** (throughput, e2e p50/p95/p99, lag per group,
DLQ/retry/duplicate rates, breaker state) and **Data quality** (late events, validation failures by reason,
label coverage, model vs rules share). Prometheus alert rules (each with a runbook in `docs/runbooks/`):
consumer lag growing for 5 min, DLQ rate above threshold, breaker open for more than 2 min, e2e p95 above target.

---

## 11. Fault-injection suite (`chaos/`, run with `make chaos`)

Each scenario is a script that (1) starts steady load with known `transaction_id`s, (2) injects the fault,
(3) waits for recovery, (4) **asserts** the outcome against Postgres and metrics, and (5) writes raw results to
`results/chaos/<scenario>/<timestamp>.json`. `make chaos` produces `results/chaos/REPORT.md` with pass/fail.

| # | Scenario | Injection | Must hold |
|---|---|---|---|
| 1 | Sink crash mid-batch | `docker kill` the sink | Every produced id stored exactly once |
| 2 | Enricher crash after Redis write | Kill between feature write and commit (test hook) | Features not double-counted |
| 3 | Duplicate storm | Re-publish 10% of events | Row count = unique ids; `duplicates_total` matches |
| 4 | Poison messages | Bad Avro, negative amount, unknown type, missing field | Each in DLQ with the right `error_class`; throughput unaffected |
| 5 | Sentinel down | Stop the Sentinel API | Breaker opens; `scored_by=rules`; recovers when back; no loss |
| 6 | Sentinel slow | Toxiproxy +3 s latency | Retries/backoff, then breaker; no loss |
| 7 | Redis down | Stop Redis for 60 s | Documented behaviour (enricher pauses, lag grows, drains after); no loss |
| 8 | Postgres slow | Toxiproxy +500 ms | Lag rises then drains; no loss |
| 9 | Rebalance | Scale a stage 1 → 3 → 1 under load | No loss, no duplicates |
| 10 | DLQ replay | Fix a "bug", replay DLQ | Replayed rows stored once; audit row written |

---

## 12. Testing strategy and quality bars

- **Unit:** feature functions (with hypothesis property tests: e.g. "adding the same event twice does not change
  features"), validators, envelope building, retry policy, breaker state machine, batch bisection.
- **Integration (testcontainers):** each stage against real Kafka/Redis/Postgres. Duplicates dropped, poison
  messages to DLQ, offsets committed only after success, graceful shutdown.
- **Contract:** a recorded Sentinel request/response fixture; the scorer's payload validates against Sentinel's
  `TransactionInput` rules. A fake Sentinel (small FastAPI app in tests) for error-path tests: 422, 429, 500,
  timeout.
- **Parity:** stream features vs batch-export features for the same 10,000 events must be identical.
- **End-to-end smoke:** compose up, produce 1,000 events, assert 1,000 rows.
- Coverage ≥ 80% on `src/`. mypy clean. ruff clean.

---

## 13. CI (`.github/workflows/ci.yml`)

Jobs: lint & types → unit → integration (testcontainers) → dbt build against a Postgres service → image build
+ Trivy + SBOM (Syft) → e2e smoke on compose → chaos smoke (scenarios 1, 3, 4 only, to keep CI time down).
gitleaks and Checkov run on every PR. Dependabot for pip, Docker and Actions. Branch protection on `main` with
required checks (public repo, as with Sentinel). Keep total CI time reasonable: cache uv and Docker layers.

---

## 14. Laptop and resource rules (hard limits)

Machine: AMD Ryzen 5 7530U (6 cores/12 threads), 15.4 GB RAM, Windows 10 Home, Docker Desktop on WSL2 capped at
10 GB (`.wslconfig`), `docker_data.vhdx` disk limit ~40 GB.

- **Budget: Tributary core ≤ 3 GB RAM** (measured with `docker stats`, saved to `results/resources/`).
- Kafka: `KAFKA_HEAP_OPTS=-Xmx512m -Xms512m`. Schema Registry heap 256 MB. Every container gets a
  `mem_limit`.
- Compose **profiles**: `core` (kafka, schema-registry, redis, postgres, pipeline services), `obs` (prometheus,
  grafana, exporters), `batch` (airflow), `faults` (toxiproxy), `sentinel` (Sentinel's inference API + its
  MLflow/MinIO/Postgres, see the integration doc). Never run everything at once during development.
- **Never run Tributary at the same time as Sentinel's kind cluster.** Tributary uses Sentinel's lightweight
  Docker Compose stack instead.
- Ports must not clash with Sentinel's compose (5432, 5000, 8000, 9000, 9001). See the port table in
  `docs/SENTINEL_INTEGRATION.md`.
- Images: slim bases, multi-stage builds, non-root user. Run `docker builder prune` advice in the README.
- `make down` stops everything; `make clean` removes volumes (asks first).

---

## 15. Phased delivery plan

For **each phase**: (1) present the plan and wait for approval, (2) implement, (3) run tests and show results,
(4) update docs/ADRs, (5) write `docs/learning/phase-N.md`, (6) give me a demo command and a "how to explain this
in an interview" summary.

### C0 — Foundations (½ week)
Repo scaffold (Section 16 layout), `pyproject.toml` + `uv.lock`, Makefile, pre-commit (ruff, mypy, gitleaks,
yaml/json checks), PR template, `.editorconfig`, `.gitignore`, `.env.example`, compose with profiles and memory
limits, `scripts/doctor.sh`, `docs/design.md`, `docs/VERSIONS.md`. ADR-0001 (delivery semantics), ADR-0002
(stage-per-service), ADR-0003 (partition key).
**Acceptance:** fresh clone → `make doctor` passes → `make up` starts `core` healthy → `make lint test` green in
CI → idle memory measured and saved.

### C1 — Happy path (1 week)
Avro schema registered; generator with account pool and scenarios; validator → enricher (features stubbed as
empty, clearly labelled) → scorer (direct Sentinel call, no breaker yet) → sink. Alembic migrations.
**Acceptance:** 10,000 generated events land in Postgres once each; e2e smoke test in CI.

### C2 — Reliability core (1½ weeks)
Section 7 in full: manual commits, idempotent producers, Redis + Postgres dedup, retry topics with delayed
reprocessing, DLQ envelope, `dead_letters` table, replay CLI + audit, graceful shutdown.
**Acceptance:** integration tests prove: duplicates dropped; each poison type lands in the DLQ with the correct
`error_class`; a crash before commit causes reprocessing without duplicate rows; replay is idempotent.

### C3 — Stateful features + resilient scoring (1 week)
Real feature functions + Redis sorted-set windows (Section 8.3), late events, micro-batch scoring with the body
size limit, 422 bisection, circuit breaker + rules fallback, alerts topic. Hypothesis property tests. Parity
harness (batch side can be a simple Python export until C4).
**Acceptance:** features correct on hand-built scenarios (drain-then-cashout, burst); enricher-crash test shows no
double counting; breaker opens/closes against the fake Sentinel; parity test green.

### C4 — Batch layer (1 week)
dbt models + tests, Airflow DAGs (`daily_marts`, `backfill`, `training_export`), training manifest, parity test
against the dbt/export output.
**Acceptance:** DAGs green in Docker; a deliberately broken data-quality test fails `daily_marts`; running
`backfill` twice gives identical marts; the training export has a manifest with a data hash.

### C5 — Observability (½ week)
All Section 10 metrics, exporters, two dashboards as JSON, alert rules, runbooks.
**Acceptance:** dashboards show live data under load; each alert fires in a forced scenario, with its runbook
linked.

### C6 — Fault injection + load (1 week)
Section 11 suite + `make chaos` report. Load test: sustained throughput and e2e p50/p95/p99 with 1, 3 and 6
partitions' worth of consumers, at a fixed rate ladder; raw outputs and hardware recorded. Find and fix at least
one real bottleneck, documented before/after.
**Acceptance:** all 10 scenarios pass and are reproducible; `results/load/` has raw data; README results table
uses only those numbers.

### C7 — CI hardening, docs, demo (½ week)
Full CI (Section 13), README (pitch, diagram, 3-command quick start, results table, screenshots), `docs/runbooks/`,
`docs/KNOWN_LIMITATIONS.md`, `DEMO_SCRIPT.md`, `docs/RESUME_EVIDENCE.md` (each resume claim → evidence file),
2–3 minute demo recording.
**Acceptance:** a stranger can clone and run `make up && make demo` from the README alone.

### C8 — Stretch (optional, at most one, only if memory allows; ADR first)
(a) Run the pipeline stages in Sentinel's kind cluster with KEDA autoscaling on consumer lag; (b) schema
evolution demo (v2 adds an optional field; old and new consumers coexist); (c) Kafka transactions for the
Kafka-to-Kafka stages with a written comparison to the idempotent approach.

---

## 16. Repository layout

```
tributary/
├── AGENTS.md  CLAUDE.md  README.md  Makefile  pyproject.toml  uv.lock  .env.example
├── docker-compose.yml            # profiles: core, obs, batch, faults, sentinel
├── schemas/                      # transaction.v1.avsc, label.v1.avsc
├── src/tributary/
│   ├── common/                   # config, kafka helpers, envelope, metrics, logging, shutdown
│   ├── generator/                # paysim.py (from Sentinel), accounts.py, scenarios.py, main.py
│   ├── validator/  enricher/  scorer/  sink/  labels/
│   ├── features/                 # pure feature functions (shared by stream + batch)
│   ├── scoring/                  # sentinel client, breaker, rules, bisection
│   ├── reliability/              # retry policy, retry consumer, dlq, replay CLI
│   └── db/                       # models, alembic/
├── dbt/   airflow/dags/   chaos/   loadtest/
├── infra/prometheus/  infra/grafana/dashboards/  infra/toxiproxy/
├── tests/unit/  tests/integration/  tests/contract/  tests/e2e/
├── results/                      # raw evidence only
└── docs/  adr/  learning/  runbooks/  design.md  VERSIONS.md  KNOWN_LIMITATIONS.md  SENTINEL_INTEGRATION.md
```

---

## 17. How to work with me

- Small steps; show me the diff summary and test output each time.
- When I ask "why", answer in plain English first, then the technical detail.
- Every phase ends with: what was built, how to demo it, what is still weak, and the interview summary.
- Prefer boring, well-known solutions. Clever code I can't explain is a liability.
- If a requirement here turns out to be wrong for the laptop or the tools, say so and propose an ADR rather than
  quietly deviating.

---

## 18. Resume evidence rules

Target bullets (fill numbers only from `results/`):
- Built a Kafka pipeline (Avro, Schema Registry) streaming PaySim transactions with per-account Redis features,
  scored by Sentinel's model API, sustaining **X events/s at p95 Y ms** end-to-end on a single laptop.
- Guaranteed effectively-once processing with idempotent sinks and feature updates, post-commit offsets,
  non-blocking retry topics and a DLQ with audited replay; **10 fault-injection scenarios** (crashes, duplicate
  storms, poison messages, model outage) pass with zero data loss.
- Orchestrated dbt marts, data-quality tests and idempotent backfills with Airflow, exporting the training data
  for Sentinel's retraining; stream/batch feature parity is enforced by tests.

`docs/RESUME_EVIDENCE.md` maps every claim to a file. Nothing goes on the resume without an entry there.

---

## 19. Phase kickoff prompts (copy/paste these)

**Session start (first message in a new chat):**
> Read `AGENTS.md`, `CLAUDE.md` and `docs/SENTINEL_INTEGRATION.md` fully. Summarise the project in 5 bullets,
> list anything ambiguous or risky (especially memory and the Sentinel contract), ask your questions, then show me
> the Phase C0 plan: files you will create, ADRs you will write, risks. Do not write code until I say "approved".

**Each later phase:**
> Start Phase C<N>. Re-read the C<N> section and acceptance criteria in `AGENTS.md`. Show the plan (files, tests,
> ADRs, risks, memory impact). Wait for "approved".

**Phase close:**
> Close Phase C<N>: run the full test suite and show output, check every acceptance criterion with evidence paths,
> update docs/ADRs/KNOWN_LIMITATIONS, write `docs/learning/phase-C<N>.md`, and give me the demo command and the
> interview summary.

**Interview prep (after C3 and at the end):**
> Quiz me on Tributary like a senior interviewer: 10 questions on delivery semantics, idempotency, ordering,
> back-pressure, failure handling and data quality. Wait for each answer, then grade it and correct me.
