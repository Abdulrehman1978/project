"""Sends generated events to `tx.raw` and their delayed labels to `tx.labels`.

Labels are held back for `label_delay_seconds` of real time and then published, the way real fraud
labels arrive long after the transaction (AGENTS.md section 6.1).
"""

from __future__ import annotations

import heapq
import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

from tributary.common import topics
from tributary.common.kafka import DeliveryTracker, Encoder, ProducerLike, key_str
from tributary.generator.clock import utc_now
from tributary.generator.core import GeneratedEvent, TributaryGenerator

log = logging.getLogger(__name__)

Pattern = Literal["steady", "spike", "diurnal"]


class GeneratorProducer:
    def __init__(
        self,
        producer: ProducerLike,
        transaction_codec: Encoder,
        label_codec: Encoder,
        label_delay_seconds: float = 10.0,
        monotonic: Callable[[], float] = time.monotonic,
        wall: Callable[[], datetime] = utc_now,
    ) -> None:
        self.producer = producer
        self.transaction_codec = transaction_codec
        self.label_codec = label_codec
        self.label_delay_seconds = label_delay_seconds
        self._monotonic = monotonic
        self._wall = wall
        self.tracker = DeliveryTracker()
        self._labels: list[tuple[float, int, str, bool]] = []
        self._seq = 0
        self.sent = 0
        self.labels_sent = 0
        self.fraud_sent = 0

    def send(self, event: GeneratedEvent) -> dict[str, Any]:
        record = {**event.transaction, "produced_at": self._wall()}
        self.producer.produce(
            topics.RAW,
            value=self.transaction_codec.encode(record),
            key=key_str(record["nameOrig"]),
            on_delivery=self.tracker,
        )
        self.producer.poll(0)
        self._seq += 1
        due = self._monotonic() + self.label_delay_seconds
        heapq.heappush(self._labels, (due, self._seq, record["transaction_id"], event.is_fraud))
        self.sent += 1
        self.fraud_sent += int(event.is_fraud)
        return record

    @property
    def labels_pending(self) -> int:
        return len(self._labels)

    def pump_labels(self, force: bool = False) -> int:
        """Publish every label whose delay has passed (all of them when `force`)."""
        now = self._monotonic()
        published = 0
        while self._labels and (force or self._labels[0][0] <= now):
            _, _, transaction_id, is_fraud = heapq.heappop(self._labels)
            label = {
                "transaction_id": transaction_id,
                "is_fraud": is_fraud,
                "labelled_at": self._wall(),
            }
            self.producer.produce(
                topics.LABELS,
                value=self.label_codec.encode(label),
                key=key_str(transaction_id),
                on_delivery=self.tracker,
            )
            published += 1
        if published:
            self.producer.poll(0)
        self.labels_sent += published
        return published

    def finish(self, sleep: Callable[[float], None] = time.sleep, timeout: float = 60.0) -> None:
        """Wait for the remaining label delays, publish them, and confirm every delivery."""
        if self._labels:
            last_due = max(due for due, *_ in self._labels)
            sleep(max(0.0, last_due - self._monotonic()))
        self.pump_labels(force=True)
        self.tracker.flush_and_check(self.producer, timeout)


@dataclass
class RunControl:
    """Settings the control API can change while the generator runs (thread-safe)."""

    rate: float = 0.0  # events per second; 0 = paused
    pattern: Pattern = "steady"
    lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def snapshot(self) -> tuple[float, Pattern]:
        with self.lock:
            return self.rate, self.pattern

    def update(self, rate: float | None = None, pattern: Pattern | None = None) -> None:
        with self.lock:
            if rate is not None:
                if rate < 0:
                    raise ValueError("rate must be >= 0")
                self.rate = rate
            if pattern is not None:
                self.pattern = pattern


def produce_count(
    generator: TributaryGenerator,
    sender: GeneratorProducer,
    count: int,
    control: RunControl,
    should_stop: Callable[[], bool] = lambda: False,
    sleep: Callable[[float], None] = time.sleep,
    monotonic: Callable[[], float] = time.monotonic,
    generator_lock: threading.Lock | None = None,
    collect_ids: bool = True,
) -> list[str]:
    """Send up to `count` events at the controlled rate.

    Returns the transaction ids in send order (empty when `collect_ids` is False, as in the
    long-running `serve` mode). Pacing: one event every 1/rate seconds, shaped by the pattern;
    after a stall it catches up by at most one second's worth of events, not in one burst.
    """
    lock = generator_lock or threading.Lock()
    ids: list[str] = []
    sent = 0
    started = monotonic()
    next_at = started
    while sent < count and not should_stop():
        rate, pattern = control.snapshot()
        if rate <= 0:
            sleep(0.1)
            sender.pump_labels()
            next_at = monotonic()
            continue
        tick = int(monotonic() - started)
        effective = generator.paysim.effective_rps(rate, pattern, tick)
        delay = next_at - monotonic()
        if delay > 0:
            sleep(delay)
        with lock:
            event = generator.next_event()
        record = sender.send(event)
        sent += 1
        if collect_ids:
            ids.append(record["transaction_id"])
        sender.pump_labels()
        next_at = max(next_at + 1.0 / effective, monotonic() - 1.0)
    return ids
