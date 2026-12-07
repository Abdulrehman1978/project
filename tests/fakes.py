"""In-memory stand-ins for Kafka clients and codecs, used by unit tests."""

from __future__ import annotations

import json
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from tributary.common.kafka import DeliveryCallback
from tributary.common.stage import MessageLike

REPO_ROOT = Path(__file__).resolve().parents[1]
SCHEMA_DIR = REPO_ROOT / "schemas"
NOW = datetime(2026, 12, 7, 12, 0, tzinfo=UTC)


def make_transaction(**overrides: Any) -> dict[str, Any]:
    """A valid decoded Transaction record (as the Avro deserializer returns it)."""
    record: dict[str, Any] = {
        "transaction_id": "3f2b8c1e-9a4d-4e6f-8b7a-1c2d3e4f5a6b",
        "event_time": datetime(2026, 12, 7, 11, 0, tzinfo=UTC),
        "produced_at": datetime(2026, 12, 7, 11, 0, 1, tzinfo=UTC),
        "step": 5,
        "type": "TRANSFER",
        "amount": 181.0,
        "nameOrig": "C1000042",
        "oldbalanceOrg": 181.0,
        "nameDest": "C1000077",
        "oldbalanceDest": 0.0,
        "schema_version": 1,
    }
    record.update(overrides)
    return record


class FakeError:
    def __init__(self, fatal: bool, text: str = "boom") -> None:
        self._fatal = fatal
        self.text = text

    def fatal(self) -> bool:
        return self._fatal

    def __str__(self) -> str:
        return self.text


class FakeMessage:
    def __init__(
        self, value: bytes | None, key: bytes | None = b"k", error: FakeError | None = None
    ) -> None:
        self._value = value
        self._key = key
        self._error = error

    def value(self) -> bytes | None:
        return self._value

    def key(self) -> bytes | None:
        return self._key

    def error(self) -> FakeError | None:
        return self._error


class FakeConsumer:
    """Returns pre-loaded batches from consume(); records commits and closing."""

    def __init__(self, batches: list[list[FakeMessage]] | None = None) -> None:
        self.batches = list(batches or [])
        self.subscribed: list[str] = []
        self.commits = 0
        self.closed = False

    def subscribe(self, topics: list[str]) -> None:
        self.subscribed = topics

    def consume(self, num_messages: int = 1, timeout: float = -1) -> Sequence[MessageLike]:
        if not self.batches:
            return []
        return self.batches.pop(0)[:num_messages]

    def commit(self, *, asynchronous: Literal[False]) -> object:
        self.commits += 1
        return []

    def close(self) -> None:
        self.closed = True


class FakeProducer:
    """Records produced messages; delivery reports fire on poll/flush (like librdkafka)."""

    def __init__(self, fail: bool = False, stuck: int = 0) -> None:
        self.messages: list[tuple[str, bytes | None, bytes | None]] = []
        self._pending: list[DeliveryCallback] = []
        self.fail = fail
        self.stuck = stuck

    def produce(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        *,
        on_delivery: DeliveryCallback | None = None,
    ) -> None:
        self.messages.append((topic, key, value))
        if on_delivery is not None:
            self._pending.append(on_delivery)

    def _deliver(self) -> int:
        count = len(self._pending)
        for callback in self._pending:
            callback(FakeError(False, "delivery failed") if self.fail else None, None)  # type: ignore[arg-type]
        self._pending = []
        return count

    def poll(self, timeout: float = 0) -> int:
        return self._deliver()

    def flush(self, timeout: float = 0) -> int:
        self._deliver()
        return self.stuck

    def topics(self) -> list[str]:
        return [t for t, _, _ in self.messages]


def _default(value: Any) -> Any:
    if isinstance(value, datetime):
        return {"__dt__": value.isoformat()}
    raise TypeError(type(value))


def _hook(obj: dict[str, Any]) -> Any:
    if "__dt__" in obj:
        return datetime.fromisoformat(obj["__dt__"])
    return obj


class JsonCodec:
    """Stands in for AvroCodec: JSON that round-trips datetimes."""

    def encode(self, record: dict[str, Any]) -> bytes:
        return json.dumps(record, default=_default).encode()

    def decode(self, data: bytes | None) -> dict[str, Any]:
        if data is None:
            raise ValueError("no data")
        decoded: dict[str, Any] = json.loads(data, object_hook=_hook)
        return decoded
