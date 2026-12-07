# ADR-0006: One Avro schema per topic, registered explicitly

## Status
Accepted (2026-12-07, Phase C1).

## Context
AGENTS.md §6.1 defines the `Transaction` event (v1) and the label. The pipeline also writes `tx.enriched`
(transaction plus features) and `tx.scored` (plus score fields), which need schemas too. We also had to decide
who registers schemas in Schema Registry, and when.

## Options considered
- **One flat record per topic** (copy the transaction fields into each schema). Simple, but the transaction
  fields could drift between topics.
- **Nested records**: `EnrichedTransaction` and `ScoredTransaction` contain the full `Transaction` as a field.
  The shape stays the same at every stage. Avro has no imports between files, so the `Transaction` definition
  is repeated inside each file.
- **Schema references** (Schema Registry 5.5+). No repetition, but more moving parts and client support to
  explain. Not needed at this size.
- **Auto-registration by producers** (the client default). Convenient, but any service can publish a new schema
  version just by deploying code.

## Decision
- `schemas/transaction.v1.avsc` (raw + valid topics), `label.v1.avsc`, `enriched.v1.avsc`,
  `scored.v1.avsc`. The enriched and scored schemas embed `tributary.Transaction`. A unit test asserts that the
  embedded copy equals `transaction.v1.avsc`, so the repetition cannot drift.
- `type` stays a string, not an enum (AGENTS.md §6.1), so unknown types reach the validator. This is tested.
- Subjects use the TopicNameStrategy (`<topic>-value`). Compatibility mode is `BACKWARD` (registry default,
  verified at C0).
- **Services never register schemas** (`auto.register.schemas=False`). The one-shot `tributary init` container
  registers them at start-up, which is idempotent. A schema change is therefore a deliberate, reviewed step, and
  Schema Registry rejects one that breaks BACKWARD compatibility.
- Features are a `map<string, null|double>`, so feature logic can add features (C3) without a schema change.
  `features_version` records which logic produced them.

## Consequences
### Positive
- Every stage reads and writes the same transaction shape. The scored record carries everything the sink needs.
- A service started with a schema that was never registered fails immediately, instead of quietly creating a new
  version.

### Negative / trade-offs
- The nested `Transaction` definition is repeated in two files. The equality test is the guard.
- A map of features is less self-documenting than named fields. The feature names are documented in AGENTS.md
  §8.3 and checked by the parity tests (C3).

## Plain-English summary
Each Kafka topic has a fixed message format, stored in Schema Registry. The later formats wrap the original
transaction instead of copying its fields, so the transaction looks the same everywhere, and a test checks the
copies match. Only a setup step is allowed to register formats, never the running services. That way a format
change is always a deliberate decision, and the registry blocks changes that would break older readers.
