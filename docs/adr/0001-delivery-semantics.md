# ADR-0001: At-least-once delivery + idempotent processing ("effectively-once")

## Status
Accepted (2026-12-07, Phase C0). Applies to every consumer built from C1 onward.

## Context
Every stage reads from Kafka, does work, writes somewhere (another topic, Redis or Postgres) and then records
its progress by committing an offset. A process can die between any two of those steps. We must choose what
happens to a message when that occurs:

- If we commit **before** the output is durable, a crash loses the message (**at-most-once**).
- If we commit **after** the output is durable, a crash makes us process it again (**at-least-once**), so the
  output may be written twice.
- **Exactly-once** in Kafka (transactions + `read_committed`) only covers Kafka-to-Kafka writes. Our outputs
  also go to Redis and Postgres, which cannot join a Kafka transaction.

## Options considered
- **At-most-once (auto-commit).** Simplest, but silently loses transactions on a crash. A fraud pipeline that
  drops payments is unacceptable.
- **Kafka transactions (exactly-once for Kafka-to-Kafka).** Correct for the validator → enricher → scorer hops,
  but does not cover the Redis feature writes or the Postgres sink, adds a transaction coordinator, and costs
  latency and memory on a single-broker laptop. Kept as an optional stretch comparison (C8b-c).
- **At-least-once + idempotent processing.** Commit only after output is durable; make every side effect safe to
  repeat, keyed by `transaction_id`.

## Decision
At-least-once delivery with idempotent processing at every stage. Concretely (AGENTS.md section 7):

1. `enable.auto.commit=false`; a stage commits an offset only after its output is durable: produced and
   acknowledged with `acks=all`, or committed to Postgres.
2. Producers use `enable.idempotence=true` and `acks=all`, so producer retries do not duplicate messages in a
   partition.
3. Duplicates are removed by key: a Redis `SET dedup:{transaction_id} 1 NX EX 86400` pre-check in the validator
   (fast path), and the Postgres primary key with `INSERT ... ON CONFLICT (transaction_id) DO NOTHING` (the real
   guarantee). Duplicates are counted in a metric.
4. Feature state is idempotent by construction: events are stored as members of a Redis sorted set
   (`ZADD acct:{nameOrig}:tx {event_time_ms} {transaction_id}`); adding the same member twice changes nothing,
   and features are computed from the set, never from counters (`INCR` would double-count on a replay).
5. Graceful shutdown on SIGTERM: stop polling, finish the in-flight batch, flush, commit, close.

The result is **effectively-once**: each transaction may be *delivered* more than once, but appears exactly once
in Postgres and is counted once in the features.

### Single-broker caveat
The local cluster has **one** Kafka broker, so every topic has replication factor 1 and `min.insync.replicas=1`.
`acks=all` then means "the one broker has it": it protects against producer retries and process crashes, but
**not** against losing the broker's disk. In production this would be RF=3, `min.insync.replicas=2`. Recorded in
`docs/KNOWN_LIMITATIONS.md`.

## Consequences
### Positive
- No message is lost when a consumer, the sink or the model service fails; the chaos suite (C6) can assert
  "every produced id is stored exactly once".
- One mechanism (idempotency keyed by `transaction_id`) also makes DLQ replay safe.
- Works across Kafka, Redis and Postgres without distributed transactions.

### Negative / trade-offs
- Every stage must be designed to tolerate repeats; a careless non-idempotent write (e.g. a counter) breaks the
  guarantee. Code review and property tests must check this.
- Duplicates still cost work (they are processed, then dropped).
- Downstream consumers of Kafka topics (not Postgres) can still see duplicates and must dedup themselves.

## Plain-English summary
We never mark a message as done until its result is safely stored, so a crash can only cause a message to be
processed again, never lost. To make "again" harmless, every write is keyed by the transaction's unique ID: the
database ignores a second insert with the same ID, and the feature store records each transaction as a set
member, so adding it twice changes nothing. Together this gives the same end result as "exactly once" without
needing distributed transactions across Kafka, Redis and Postgres. The one honest gap is that our single local
Kafka broker has no replicas, so losing its disk would lose data.
