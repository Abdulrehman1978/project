"""Kafka client settings and Avro serialization shared by every stage (ADR-0001, ADR-0006)."""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any, Protocol

from confluent_kafka import KafkaError, Message
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from tributary.common.config import Settings

log = logging.getLogger(__name__)


def producer_config(settings: Settings, client_id: str) -> dict[str, Any]:
    """Idempotent producer: retries can't duplicate or reorder messages within a partition, and
    `acks=all` means a send only succeeds once the in-sync replicas have it (ADR-0001)."""
    return {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "client.id": client_id,
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 5,
    }


def consumer_config(settings: Settings, group_id: str) -> dict[str, Any]:
    """Manual commits only: a stage commits after its output is durable (ADR-0001)."""
    return {
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": group_id,
        "client.id": group_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "enable.partition.eof": False,
    }


def registry_client(settings: Settings) -> SchemaRegistryClient:
    return SchemaRegistryClient({"url": settings.schema_registry_url})


class AvroCodec:
    """Serialize/deserialize one topic's values with its registered schema.

    `auto.register.schemas=False`: the schema must already be registered by `tributary init`, so a
    service can never silently publish a new schema version (ADR-0006).
    """

    def __init__(self, registry: SchemaRegistryClient, schema_str: str, topic: str) -> None:
        self.topic = topic
        self._ctx = SerializationContext(topic, MessageField.VALUE)
        self._ser = AvroSerializer(registry, schema_str, conf={"auto.register.schemas": False})
        self._de = AvroDeserializer(registry, schema_str)

    def encode(self, record: dict[str, Any]) -> bytes:
        data = self._ser(record, self._ctx)
        if not isinstance(data, bytes):
            raise ValueError("serializer returned no data")
        return data

    def decode(self, data: bytes | None) -> dict[str, Any]:
        record = self._de(data, SerializationContext(self.topic, MessageField.VALUE))
        if not isinstance(record, dict):
            raise ValueError(f"expected an Avro record, got {type(record).__name__}")
        return record


class Encoder(Protocol):
    def encode(self, record: dict[str, Any]) -> bytes: ...


class RecordCodec(Encoder, Protocol):
    def decode(self, data: bytes | None) -> dict[str, Any]: ...


DeliveryCallback = Callable[[KafkaError | None, Message], None]


class ProducerLike(Protocol):
    """The part of confluent_kafka.Producer the stages use (lets unit tests pass a fake).
    `on_delivery` is keyword-only, as all callers pass it by name."""

    def produce(
        self,
        topic: str,
        value: bytes | None = ...,
        key: bytes | None = ...,
        *,
        on_delivery: DeliveryCallback | None = ...,
    ) -> None: ...
    def poll(self, timeout: float = ...) -> int: ...
    def flush(self, timeout: float = ...) -> int: ...


class _Flushable(Protocol):
    def flush(self, timeout: float = ...) -> int: ...


class DeliveryTracker:
    """Collects delivery reports so a stage can check every produced message was acknowledged
    before it commits its input offsets."""

    def __init__(self) -> None:
        self.errors: list[KafkaError] = []
        self.delivered = 0

    def __call__(self, err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            self.errors.append(err)
        else:
            self.delivered += 1

    def flush_and_check(self, producer: _Flushable, timeout: float = 30.0) -> None:
        """Wait for all outstanding messages; raise if any failed or did not finish in time."""
        remaining = producer.flush(timeout)
        if remaining:
            raise RuntimeError(f"{remaining} messages still in flight after {timeout} s")
        if self.errors:
            first = self.errors[0]
            count = len(self.errors)
            self.errors = []
            raise RuntimeError(f"{count} messages failed delivery, first error: {first}")


def key_str(value: str) -> bytes:
    return value.encode("utf-8")
