# ADR-0002: One service (consumer group) per pipeline stage

## Status
Accepted (2026-12-07, Phase C0). Memory impact to be measured in C1; see "Escape hatch".

## Context
The pipeline has distinct steps: validate + dedup, enrich (stateful features), score (model call), sink
(Postgres), label sink. They could run as one consumer that does everything, or as separate stages connected by
Kafka topics (`tx.raw` → `tx.valid` → `tx.enriched` → `tx.scored`).

## Options considered
- **One "do everything" consumer.** Fewest processes and least memory; no intermediate topics. But a failure
  anywhere blocks everything, you cannot tell which step failed from lag alone, you cannot scale the slow step
  (scoring) on its own, and the fault-injection suite cannot kill "just the enricher".
- **One service per stage, connected by topics.** Each stage has its own consumer group, offsets, lag, metrics
  and failure domain. Costs more processes, more topics and one more network hop per stage.

## Decision
One service per stage, each in its own consumer group with its own committed offsets:
`validator`, `enricher`, `scorer`, `sink`, `label-sink` (plus `generator`, `model-service`, retry consumers).
Each runs as its own container in the `core` compose profile with its own `mem_limit`.

**Escape hatch (AGENTS.md section 4.2):** if measured memory exceeds the 3 GB core budget, several stages may run
as separate consumer groups *inside one container* (one process, several groups). The stage boundaries,
topics and offsets stay the same, so the guarantees and the chaos scenarios do not change. We measure first.

## Consequences
### Positive
- Failures are isolated and visible: consumer lag per group shows exactly which stage is behind.
- Each stage scales and restarts on its own; the chaos suite can kill one stage and assert recovery.
- Intermediate topics are replayable checkpoints (e.g. re-score `tx.enriched` without re-validating).

### Negative / trade-offs
- More containers (each Python service ~60-120 MB) and more topics on a memory-limited laptop.
- Extra end-to-end latency: one produce/consume hop per stage.
- Every stage must apply the ADR-0001 rules on its own.

## Plain-English summary
Instead of one program doing all the work, each step of the pipeline is its own small service that reads from
one Kafka topic and writes to the next. If one step breaks or slows down, we can see exactly which one, restart
it alone, and the others keep their progress. This is also what lets the fault-injection tests crash a single
step and prove nothing was lost. The price is more processes and a little more latency; if memory gets tight we
can run several steps inside one container without changing how they behave.
