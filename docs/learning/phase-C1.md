# Phase C1: what you should be able to explain

## What was built
- **Generator:**
  - Sentinel's PaySim logic, copied unchanged and tested equal to the reference.
  - An account pool (5,000 accounts, Zipf 0.8, real balances) and a simulated clock that never runs ahead of
    real time.
  - Three fraud scenarios: ATO drain, card testing and velocity spike.
  - Delayed labels.
  - A CLI and a control API on 8100.
- **Model service:** Sentinel's API (same schema, status codes and limits), a deterministic
  HistGradientBoosting model with a model card, and its own rate limiter.
- **Five stages:** validator, enricher (stub), scorer, sink and label sink. They share one loop: consume, make
  the output durable, then commit.
- **Setup and packaging:** Avro schemas registered once by `tributary init`, Alembic migrations, and one image
  for every service.
- **Tests:** unit tests, contract tests (in-process and live), and an end-to-end smoke test, all running in CI.

## Concepts

**Commit after durable output.** The base `Stage.run_once()` calls `handle()`, which produces messages and then
waits for every delivery report (`flush_and_check`). Only after that does it commit offsets. If anything fails
first, nothing is committed and the batch comes back. This is ADR-0001 in about ten lines.

**Idempotent producer.** `enable.idempotence=true` gives each producer an ID and numbers every message per
partition, so the broker throws away a resent duplicate. It protects against the *producer's own* retries. It
does not protect against the *consumer* processing a message twice. That is the sink's primary key's job.

**`ON CONFLICT DO NOTHING ... RETURNING`.** The insert returns only the rows it actually inserted. The sink
compares that count with the batch size to count duplicates, without a second query.

**Schema Registry wire format.** Each Avro message starts with a magic byte and a 4-byte schema ID, followed by
the binary record. The consumer looks the writer's schema up by that ID. Because services cannot auto-register
(ADR-0006), producing with an unregistered schema fails instead of silently creating version N+1.

**Micro-batching against a rate limit.** At 200 requests a minute, one transaction per request caps throughput
at 3.3 transactions a second. Batches of 100 raise the ceiling roughly 100-fold, if the body stays under 64 KB.
A test proves 100 worst-case items fit, and that 500 do not.

**Deterministic training.** A seeded generator, a fixed start time, a seeded split and `random_state` on the
model give the same data hash, the same model card and the same predictions. A unit test checks this.

## Likely interview questions (with model answers)

1. **Walk me through what happens if the sink crashes after inserting rows but before committing the offset.**
   On restart the consumer resumes from the last committed offset, so the same messages come back. The insert
   uses `ON CONFLICT (transaction_id) DO NOTHING`, so the rows already there are skipped, and `RETURNING` shows
   zero new rows for them. No duplicates, no loss. The cost is some repeated work.

2. **Why does your scorer send batches, and how did you pick 100?**
   The model API allows 200 requests a minute per client and rejects bodies over 64 KB. One-by-one scoring would
   cap us near 3 transactions a second. 100 is the spec's default, and a unit test shows 100 worst-case
   transactions (64-character IDs, large amounts) fit under 64 KB while 500 don't. That is why C3 must split
   batches by size, not just by count.

3. **Your model has PR-AUC 0.998. Is it good?**
   No, the data is easy. PaySim drain fraud empties the whole balance, which is trivially detectable, and the
   card-testing scenario uses tiny amounts. The model card's per-source recall shows the one hard case:
   velocity spikes, where each transaction looks normal (71% recall). That is the case per-account features
   should help with in C3, and I'll measure whether they do.

4. **Why is `type` a string and not an Avro enum?**
   With an enum, an unknown value such as `CRYPTO_WIRE` fails at deserialization, so the message never reaches
   the validator and can't be dead-lettered with a clear reason. As a string it deserializes fine, and the
   validator rejects it with `type:literal_error`. This is tested.

5. **How do you know the whole stack fits in your memory budget?**
   `make mem` sampled `docker stats` during a 10,000-event run: 1,458 MiB peak for all 11 containers, against a
   3 GB budget. The raw file, with the hardware, is in `results/resources/`. Kafka is the biggest container at
   about 620 MiB; each Python stage is 50–70 MiB.

## Weak spots to own
- The enricher is a stub. Invalid events are skipped, not dead-lettered. Any model API error stops the scorer.
  All of these are deliberate and come in C2–C3.
- Latency numbers come from a happy-path run, not a load test, and the first 15 seconds are slower for reasons
  not yet investigated.
