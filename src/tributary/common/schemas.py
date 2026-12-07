"""Avro schemas: where they live, which subject each topic uses, and explicit registration.

Services never auto-register schemas (ADR-0006). A one-shot `tributary init` registers them, so a
schema change is a deliberate step that Schema Registry checks for BACKWARD compatibility.
Subjects use the default TopicNameStrategy: `<topic>-value`.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Protocol

from confluent_kafka.schema_registry import Schema

from tributary.common import topics

TRANSACTION = "transaction.v1.avsc"
LABEL = "label.v1.avsc"
ENRICHED = "enriched.v1.avsc"
SCORED = "scored.v1.avsc"

# Topic -> schema file for the value. Retry topics and the DLQ carry the original bytes (C2).
TOPIC_SCHEMAS: dict[str, str] = {
    topics.RAW: TRANSACTION,
    topics.VALID: TRANSACTION,
    topics.ENRICHED: ENRICHED,
    topics.SCORED: SCORED,
    topics.LABELS: LABEL,
}


def subject_for(topic: str) -> str:
    return f"{topic}-value"


def load_schema(schema_dir: str | Path, filename: str) -> str:
    """Return the schema file's text, after checking it is valid JSON."""
    text = (Path(schema_dir) / filename).read_text(encoding="utf-8")
    json.loads(text)
    return text


def load_parsed(schema_dir: str | Path, filename: str) -> dict[str, Any]:
    parsed: dict[str, Any] = json.loads(load_schema(schema_dir, filename))
    return parsed


class _Registry(Protocol):
    def register_schema(self, subject_name: str, schema: Schema) -> int: ...


def register_all(registry: _Registry, schema_dir: str | Path) -> dict[str, int]:
    """Register every topic's value schema. Re-registering an identical schema is a no-op that
    returns the existing id, so this is safe to run on every start-up."""
    ids: dict[str, int] = {}
    for topic, filename in TOPIC_SCHEMAS.items():
        schema = Schema(load_schema(schema_dir, filename), schema_type="AVRO")
        ids[subject_for(topic)] = registry.register_schema(subject_for(topic), schema)
    return ids
