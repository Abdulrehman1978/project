# ADR-0003: Partition key is `nameOrig` (the origin account)

## Status
Accepted (2026-12-07, Phase C0).

## Context
Kafka only guarantees order **within a partition**. The enricher computes per-account features (counts in a
window, time since the last transaction, drain-then-cash-out) from that account's history, so it needs all events
for one account, in order, handled by one consumer at a time. The topics have 6 partitions (AGENTS.md
section 4.1).

## Options considered
- **Key by `transaction_id`.** Perfect load spreading, but one account's events land on different partitions
  and consumers, so per-account state would be updated concurrently and out of order.
- **No key (round-robin / sticky).** Same problem, plus no ordering at all.
- **Key by `nameOrig`.** All events of an account go to one partition (`hash(key) % partitions`) and are read in
  order by the single consumer that owns that partition.
- **Key by `nameDest`.** Needed for "money received" features, but breaks ordering for the sender-side features,
  which are the majority.

## Decision
`tx.raw`, `tx.valid`, `tx.enriched`, `tx.scored` and `tx.alerts` are keyed by `nameOrig`. Retry topics and the DLQ
keep the original key. `tx.labels` is keyed by `transaction_id` (labels have no per-account ordering need).

The one feature that looks at the *receiving* side (`drain_then_cashout_flag`: a CASH_OUT from an account that
recently *received* a TRANSFER) cannot rely on partition ordering, because the TRANSFER is keyed by its sender.
Planned design for C3: the enricher also records incoming TRANSFERs per `nameDest` in Redis, which all enricher
instances share, and the feature reads that history. A CASH_OUT processed before its TRANSFER (they sit in
different partitions) can miss the flag; C3 must test this case and document the behavior.

## What happens during a rebalance
When consumers join or leave (scaling 1 → 3 → 1, or a crash), Kafka moves partitions between consumers:

1. The old owner stops; anything it processed but did not commit will be **re-delivered** to the new owner.
   ADR-0001 makes that harmless (idempotent writes, sorted-set features).
2. Order **within** the partition is preserved: the new owner starts at the last committed offset.
3. Two consumers never own the same partition at the same time **within one group**, but a consumer that was
   kicked out (e.g. a long GC pause) may still finish an in-flight batch. Again ADR-0001 handles the repeat.
4. Planned for C2: the cooperative-sticky assignor, so unaffected partitions keep being processed during a
   rebalance. Not configured yet.

## Consequences
### Positive
- Per-account ordering for free; no locks around per-account state.
- Late and repeated events are the only ordering anomalies to handle, and both are explicitly designed for.

### Negative / trade-offs
- **Hot keys:** a very busy account (the Zipf-skewed account pool makes some accounts busy) loads one partition
  more than others. Measured in the C6 load tests.
- Parallelism is capped at the partition count (6) per stage.
- Changing the partition count later remaps accounts to different partitions and breaks ordering during the
  change; partition counts are fixed up front.

## Plain-English summary
Each message is labelled with the sender's account number, and Kafka sends every message with the same label to
the same partition, which only one consumer reads at a time, in order. That means an account's transactions are
always processed one after another, so its running features (how many payments in the last hour, and so on) are
computed correctly without locks. When consumers are added or removed, some messages may be processed twice, but
our idempotent design makes that harmless. The downside is that a very busy account can make one partition busier
than the others.
