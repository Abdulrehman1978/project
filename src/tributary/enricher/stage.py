"""Enricher stage.

**STUB (Phase C1).** Every event gets an empty feature map and `features_version = "stub-c1"`.
The real per-account features (Redis sorted-set windows, AGENTS.md section 8.3) replace this in C3.
Listed in docs/KNOWN_LIMITATIONS.md.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime

from tributary.common import topics
from tributary.common.clock import utc_now
from tributary.common.kafka import DeliveryTracker, Encoder, ProducerLike, RecordCodec
from tributary.common.stage import ConsumerLike, Heartbeat, MessageLike, Stage, StopFlag

FEATURES_VERSION = "stub-c1"


class EnricherStage(Stage):
    name = "enricher"

    def __init__(
        self,
        consumer: ConsumerLike,
        producer: ProducerLike,
        valid_codec: RecordCodec,
        enriched_codec: Encoder,
        stop: StopFlag,
        max_batch: int = 500,
        poll_timeout: float = 0.2,
        heartbeat: Heartbeat | None = None,
        now_fn: Callable[[], datetime] = utc_now,
    ) -> None:
        super().__init__(consumer, topics.VALID, max_batch, poll_timeout, stop, heartbeat)
        self.producer = producer
        self.valid_codec = valid_codec
        self.enriched_codec = enriched_codec
        self.now_fn = now_fn
        self.tracker = DeliveryTracker()

    def handle(self, messages: list[MessageLike]) -> None:
        enriched_at = self.now_fn()
        for msg in messages:
            transaction = self.valid_codec.decode(msg.value())
            record = {
                "transaction": transaction,
                "features": {},  # STUB until C3
                "features_version": FEATURES_VERSION,
                "enriched_at": enriched_at,
            }
            self.producer.produce(
                topics.ENRICHED,
                value=self.enriched_codec.encode(record),
                key=msg.key() or b"",
                on_delivery=self.tracker,
            )
        self.tracker.flush_and_check(self.producer)
