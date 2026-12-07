# Phase C0 — what you should be able to explain

## What was built
- A Python 3.11 project managed by `uv` with a committed `uv.lock`, strict mypy, ruff, pytest with an 80%
  coverage gate, pre-commit hooks and a CI workflow (lint/types, unit tests, gitleaks, compose validation).
- A Docker Compose `core` profile: one Kafka broker in KRaft mode, Schema Registry, Redis and Postgres. Each has
  a memory limit, a healthcheck and a non-root user.
- Safety scripts: `make doctor` (prerequisites), a guard that stops `make up` from running beside Sentinel's
  kind cluster, and `make mem`, which saves raw memory measurements to `results/resources/`.
- Four ADRs: delivery semantics, stage-per-service, partition key, and the C0 environment decisions.

## Concepts

**KRaft.** Kafka used to need a separate ZooKeeper cluster to store metadata (which topics exist, who leads each
partition). Since Kafka 4.0 it stores this itself with a Raft-based controller quorum. Our single container is
both broker and controller (`KAFKA_PROCESS_ROLES=broker,controller`). It is one fewer system to run, and it saves
memory.

**Listeners.** A broker tells clients which address to reconnect to (the *advertised* listener). Containers
must reach it as `kafka:9092` and the host as `localhost:29092`, so there are two listeners. Getting this wrong
is the classic "connects, then hangs" Kafka bug.

**Delivery semantics (ADR-0001).** At-most-once, at-least-once and exactly-once differ in *when you commit the
offset* relative to *making the output durable*. We commit after the output is durable (at-least-once) and make
every write idempotent, which gives effectively-once results.

**Replication factor 1.** With one broker, `acks=all` cannot mean "written to several machines". Be ready to say
what production would use: RF=3 and `min.insync.replicas=2`.

**Memory limits vs usage.** `mem_limit` is a ceiling the kernel enforces (the container is OOM-killed above it).
Usage is what `docker stats` shows. The 3 GB budget is about measured usage; limits are a safety net. For a JVM
you also fix the heap (`-Xmx`) inside the limit, because heap is not the JVM's only memory (metaspace, threads,
direct buffers).

**Fail fast configuration.** `pydantic-settings` loads `TRIBUTARY_*` variables into a typed object at start-up.
A wrong port or a client timeout that is not longer than the server's 5 s timeout stops the service immediately
with a clear error, instead of failing later in a confusing way.

## Likely interview questions (with model answers)

1. **Why at-least-once and not exactly-once?**
   Kafka's exactly-once (transactions) only covers writes to Kafka. Our results also go to Redis and Postgres,
   which can't join a Kafka transaction. So we commit offsets only after output is durable (nothing is lost) and
   make every write idempotent by `transaction_id` (repeats are harmless). That gives exactly-once *results*
   without distributed transactions.

2. **What does `acks=all` guarantee on your setup?**
   Only that the single broker has written the message. It protects against producer retries and client
   crashes, not against losing the broker's disk, because there are no replicas. In production I would use
   three brokers, RF=3 and `min.insync.replicas=2`, so a write survives one broker failing.

3. **Why key by `nameOrig`?**
   Kafka orders messages only within a partition, and the key decides the partition. Keying by the sender's
   account sends all of an account's events to one partition, read in order by one consumer, so per-account
   features are correct without locks. The costs are hot partitions for very busy accounts, and parallelism
   capped at the partition count.

4. **Why separate services per stage instead of one consumer?**
   Isolation and evidence. Each stage has its own offsets and lag, so I can see which step is behind, scale or
   restart it alone, and the chaos suite can kill one stage and prove nothing was lost. The costs are more
   processes and an extra hop per stage. If memory is tight, stages can share a container as separate consumer
   groups.

5. **How do you know the stack fits in 3 GB?**
   I don't assume it: `make mem` samples `docker stats` several times and saves the raw lines, a summary and the
   hardware to `results/resources/`. The peak total is the highest *simultaneous* total across samples, not the
   sum of each container's own peak, which would overstate it.

## Weak spots to own in an interview
- No pipeline code yet. C0 only proves the platform and tooling.
- Single broker, no auth or TLS. These are deliberate local-development choices, listed in
  `docs/KNOWN_LIMITATIONS.md`.
