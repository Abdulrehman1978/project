"""Kafka topics (AGENTS.md section 4.1), defined once and created idempotently.

Every service and test imports topic names from here, so a typo cannot create a second topic
(auto-creation is also disabled on the broker).
"""

from __future__ import annotations

import logging
from concurrent.futures import Future
from dataclasses import dataclass
from typing import Any, Protocol

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.cimpl import NewTopic

log = logging.getLogger(__name__)

DAY_MS = 24 * 60 * 60 * 1000

RAW = "tx.raw"
VALID = "tx.valid"
ENRICHED = "tx.enriched"
SCORED = "tx.scored"
RETRY_5S = "tx.retry.5s"
RETRY_1M = "tx.retry.1m"
DLQ = "tx.dlq"
LABELS = "tx.labels"
ALERTS = "tx.alerts"


@dataclass(frozen=True)
class TopicSpec:
    name: str
    partitions: int
    retention_ms: int
    key: str


TOPICS: tuple[TopicSpec, ...] = (
    TopicSpec(RAW, 6, 7 * DAY_MS, "nameOrig"),
    TopicSpec(VALID, 6, 3 * DAY_MS, "nameOrig"),
    TopicSpec(ENRICHED, 6, 3 * DAY_MS, "nameOrig"),
    TopicSpec(SCORED, 6, 7 * DAY_MS, "nameOrig"),
    TopicSpec(RETRY_5S, 3, 1 * DAY_MS, "original key"),
    TopicSpec(RETRY_1M, 3, 1 * DAY_MS, "original key"),
    TopicSpec(DLQ, 3, 30 * DAY_MS, "original key"),
    TopicSpec(LABELS, 3, 7 * DAY_MS, "transaction_id"),
    TopicSpec(ALERTS, 3, 7 * DAY_MS, "nameOrig"),
)


class _Admin(Protocol):
    """The part of confluent_kafka.admin.AdminClient used here (lets tests pass a fake)."""

    def create_topics(
        self, new_topics: list[NewTopic], **kwargs: Any
    ) -> dict[str, Future[Any]]: ...
    def list_topics(self, topic: str | None = None, timeout: float = -1) -> Any: ...


def create_topics(
    admin: _Admin,
    specs: tuple[TopicSpec, ...] = TOPICS,
    replication_factor: int = 1,
    timeout: float = 30.0,
) -> list[str]:
    """Create missing topics; verify existing ones have the expected partition count.

    Returns the names that were created. Raises if an existing topic has a different partition
    count, because changing it later would remap accounts to partitions (ADR-0003).
    """
    new = [
        NewTopic(
            s.name,
            num_partitions=s.partitions,
            replication_factor=replication_factor,
            config={"retention.ms": str(s.retention_ms)},
        )
        for s in specs
    ]
    created: list[str] = []
    for name, future in admin.create_topics(new).items():
        try:
            future.result(timeout)
            created.append(name)
            log.info("created topic", extra={"topic": name})
        except KafkaException as exc:
            err = exc.args[0]
            if isinstance(err, KafkaError) and err.code() == KafkaError.TOPIC_ALREADY_EXISTS:
                continue
            raise

    existing = admin.list_topics(timeout=timeout).topics
    for s in specs:
        actual = len(existing[s.name].partitions)
        if actual != s.partitions:
            raise RuntimeError(
                f"topic {s.name} has {actual} partitions, expected {s.partitions}; "
                "fix it by hand (changing partitions remaps keys)"
            )
    return created
