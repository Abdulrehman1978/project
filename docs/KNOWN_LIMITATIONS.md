# Known limitations

Honest list of what is missing, stubbed or weaker than production. Updated every phase.

## Current status (Phase C1: happy path only)

### Stubs (labelled in code)
- **The enricher is a STUB.** Every event gets an empty feature map and `features_version = "stub-c1"`
  (`src/tributary/enricher/stage.py`). Real per-account Redis features arrive in C3.

### Not built yet (by phase)
- **No dead-letter queue, retries or deduplication (C2).**
  - The validator logs and **skips** invalid events, so they are counted but not kept.
  - A message that cannot be deserialized **stops** that stage (crash, then restart, then crash again) instead
    of going to the DLQ.
  - The Redis `SET NX` pre-check does not exist yet. The Postgres primary key already makes the sink
    idempotent.
- **No graceful-shutdown test (C2).** SIGTERM sets a stop flag and the loop finishes its batch and commits, but
  no automated test covers it yet.
- **The scorer has no resilience (C3).** Any model API error (429, 5xx, timeout, 422) stops the scorer, with no
  retries, circuit breaker, rules fallback or 422 bisection. A batch over 64 KB is an error instead of being
  split. The default batch size (100) is tested to fit under 64 KB even with 64-character IDs
  (`test_largest_default_batch_fits_in_64_kb`).
- **No alerts topic consumer or `tx.alerts` writes yet (C3).** The topic exists.
- **No metrics on the pipeline stages (C5).** Only the model service exposes `/metrics`.
- **No integration tests with testcontainers (C2).** Stage logic is unit-tested with fakes. The real
  Kafka/Postgres path is covered by the end-to-end smoke test (`make e2e`, and in CI).
- **No `make chaos` / `make demo` yet (C6/C7).**

### Measured, with caveats
- **Latency numbers are not a load test.** The 10,000-event happy-path runs give, from produced to stored:
  - on a warm stack, p50 734 ms, p95 2,035 ms, p99 2,664 ms
    (`results/e2e/happy-path-10000-20261207T124832Z.json`);
  - straight after a rebuild, p95 5,307 ms (`results/e2e/happy-path-10000-20261207T124605Z.json`).

  The per-5-second breakdown in the warm file shows the first 15 s slower, at 1.0–1.4 s on average, then
  mostly 0.55–0.94 s. The final, partial slice averaged 1.8 s, mostly in the scored-to-stored hop. The causes
  have not been investigated. Proper load tests are C6.
- **Both 10,000-event runs and the load memory run were taken on an uncommitted working tree**
  (`git_dirty: true`), during C1 development.
- **The machine was not quiet during those runs.** An unrelated test run from another project (`pytest -n 4`)
  was running in the same WSL VM (4 vCPUs) the whole time, and its CPU use then was not recorded. The C1 latency
  numbers may be pessimistic. C6 load tests must check that nothing else is running and record it.
- **Model metrics come from synthetic data**, where fraud is easy to separate (ADR-0007). Test PR-AUC 0.998
  says nothing about real-world performance.

### Generator caveats
- Amounts are capped by real account balances, so the `covariate_shift` drift mode (an amount multiplier) is
  damped when an account can't afford the multiplied amount.
- A scenario transaction the account can no longer pay for is skipped (counted as `scenario_skipped`).
- Junk/poison modes (bad Avro, negative amounts, duplicates) are not built yet (C2).

## By design (local, single-laptop project)
- **Single Kafka broker, replication factor 1.** `acks=all` only means "the one broker has it". Losing the
  broker's volume loses data. Production would use RF=3 and `min.insync.replicas=2` (ADR-0001).
- **No authentication or TLS** on Kafka, Schema Registry, Redis, Postgres or the model service. Ports are
  published on the host for local development only (the model service and the generator API only on
  127.0.0.1). The Postgres password comes from a git-ignored `.env`.
- **The model artifact is loaded with joblib (pickle).** Only artifacts built in this repo are loaded.
- **The image is large**: about 760 MB, as `docker image ls` reported on 2026-12-07, because of scikit-learn
  and SciPy. It is shared by every service (ADR-0008).
- **Redis durability:** AOF with `appendfsync everysec`, so up to about 1 s of Redis writes can be lost on a
  crash. Dedup keys are only a fast pre-check; the Postgres primary key is the real guarantee (ADR-0001). Lost
  feature-window entries would be a correctness gap, which chaos scenario 7 (C6) will measure.
- **Redis `maxmemory 192mb` with `noeviction`.** When full, writes fail loudly instead of silently evicting
  feature or dedup state. Window trimming (C3) keeps usage bounded.
- **Load-test hardware:** WSL2 is capped at 10 GB RAM and **4 vCPUs** (`.wslconfig`), not the laptop's full
  12 threads. All results must record this.
