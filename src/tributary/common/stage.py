"""The consume → process → make durable → commit loop that every pipeline stage shares.

Order of operations (ADR-0001):
  1. consume a batch of messages,
  2. `handle()` processes them and makes the output durable (produced + acknowledged, or committed
     to Postgres) before returning,
  3. only then commit the consumer offsets.
A crash anywhere before step 3 means the batch is consumed again: at-least-once delivery.
"""

from __future__ import annotations

import logging
import signal
import threading
import time
from abc import ABC, abstractmethod
from collections.abc import Sequence
from pathlib import Path
from types import FrameType
from typing import Literal, Protocol

log = logging.getLogger(__name__)


class KafkaErrorLike(Protocol):
    def fatal(self) -> bool: ...


class MessageLike(Protocol):
    """The part of confluent_kafka.Message the stages use."""

    def value(self) -> bytes | None: ...
    def key(self) -> bytes | None: ...
    def error(self) -> KafkaErrorLike | None: ...


class ConsumerLike(Protocol):
    """The part of confluent_kafka.Consumer the stages use (lets unit tests pass a fake)."""

    def subscribe(self, topics: list[str]) -> None: ...
    def consume(self, num_messages: int = 1, timeout: float = -1) -> Sequence[MessageLike]: ...
    def commit(self, *, asynchronous: Literal[False]) -> object: ...
    def close(self) -> None: ...


class StopFlag:
    """Set on SIGTERM/SIGINT; the loop finishes its current batch, commits and exits."""

    def __init__(self) -> None:
        self._event = threading.Event()

    def set(self) -> None:
        self._event.set()

    def is_set(self) -> bool:
        return self._event.is_set()

    def install_signal_handlers(self) -> None:
        def _handler(signum: int, _frame: FrameType | None) -> None:
            log.info("stop requested", extra={"signal": signum})
            self.set()

        signal.signal(signal.SIGTERM, _handler)
        signal.signal(signal.SIGINT, _handler)


class Heartbeat:
    """Writes the current time to a file on every loop iteration; the container healthcheck
    (`python -m tributary.common.health`) fails when the file goes stale."""

    def __init__(self, path: str | None) -> None:
        self.path = Path(path) if path else None

    def beat(self) -> None:
        if self.path is not None:
            self.path.write_text(f"{time.time():.3f}\n", encoding="utf-8")


class Stage(ABC):
    """Base class for a consumer stage. Subclasses implement `handle()`."""

    name: str = "stage"

    def __init__(
        self,
        consumer: ConsumerLike,
        input_topic: str,
        max_batch: int,
        poll_timeout: float,
        stop: StopFlag,
        heartbeat: Heartbeat | None = None,
    ) -> None:
        self.consumer = consumer
        self.input_topic = input_topic
        self.max_batch = max_batch
        self.poll_timeout = poll_timeout
        self.stop = stop
        self.heartbeat = heartbeat or Heartbeat(None)
        self.batches = 0
        self.messages = 0

    @abstractmethod
    def handle(self, messages: list[MessageLike]) -> None:
        """Process a batch and make its output durable before returning."""

    def poll_batch(self) -> list[MessageLike]:
        """Consume up to `max_batch` messages, dropping (and logging) non-fatal client errors."""
        batch: list[MessageLike] = []
        for msg in self.consumer.consume(self.max_batch, self.poll_timeout):
            err = msg.error()
            if err is None:
                batch.append(msg)
            elif err.fatal():
                raise RuntimeError(f"fatal Kafka error: {err}")
            else:
                log.warning("kafka error", extra={"error": str(err)})
        return batch

    def run_once(self) -> int:
        """One iteration: poll, handle, commit. Returns how many messages were handled."""
        self.heartbeat.beat()
        batch = self.poll_batch()
        if not batch:
            return 0
        self.handle(batch)
        # Output is durable; now it is safe to record progress.
        self.consumer.commit(asynchronous=False)
        self.batches += 1
        self.messages += len(batch)
        return len(batch)

    def run(self) -> None:
        self.consumer.subscribe([self.input_topic])
        log.info("stage started", extra={"topic": self.input_topic, "max_batch": self.max_batch})
        try:
            while not self.stop.is_set():
                self.run_once()
        finally:
            self.close()
            log.info("stage stopped", extra={"batches": self.batches, "messages": self.messages})

    def close(self) -> None:
        self.consumer.close()
