# Known limitations

Honest list of what is missing, stubbed or weaker than production. Updated every phase.

## Current status (Phase C0)
- **Only infrastructure exists.** Kafka, Schema Registry, Redis and Postgres run in the `core` profile. There are
  no topics, schemas, model service or pipeline stages yet (C1+). No throughput or latency numbers exist yet.
- **Memory is measured idle only** (784.6 MiB peak, `results/resources/idle-core-20261207T114539Z.json`). It
  says nothing about memory under load. That run also had an uncommitted Schema Registry health-check change
  (`git_dirty: true`), which only affects the health probe.
- **CI covers lint, types, unit tests, secret scan and compose validation only.** Integration, dbt, image
  scanning, SBOM, e2e and chaos jobs come in later phases (AGENTS.md section 13).
- **No `make chaos` / `make demo` yet.** They are added in C6/C7, not stubbed.

## By design (local, single-laptop project)
- **Single Kafka broker, replication factor 1.** `acks=all` only means "the one broker has it". Losing the
  broker's volume loses data. Production would use RF=3 and `min.insync.replicas=2` (ADR-0001).
- **No authentication or TLS** on Kafka, Schema Registry, Redis or Postgres. Ports are published on the host
  for local development only. The Postgres password comes from a git-ignored `.env`.
- **Redis durability:** AOF with `appendfsync everysec`, so up to about 1 s of Redis writes can be lost on a
  crash. Dedup keys are only a fast pre-check; the Postgres primary key is the real guarantee (ADR-0001). Lost
  feature-window entries would be a correctness gap, which chaos scenario 7 (C6) will measure.
- **Redis `maxmemory 192mb` with `noeviction`.** When full, writes fail loudly instead of silently evicting
  feature or dedup state. Window trimming (C3) keeps usage bounded.
- **Load-test hardware:** WSL2 is capped at 10 GB RAM and **4 vCPUs** (`.wslconfig`), not the laptop's full
  12 threads. All results must record this.
