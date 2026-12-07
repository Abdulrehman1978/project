"""Validator stage.

C1 behavior (happy path): valid events go to tx.valid; invalid ones are logged, counted and
skipped. **Known gap until C2:** skipped events are not dead-lettered yet, and a message that
cannot be deserialized stops the stage (it is not skipped). Deduplication (Redis + Postgres) is
also C2. Both are listed in docs/KNOWN_LIMITATIONS.md.
"""

from __future__ import annotations

import logging
from collections import Counter
from collections.abc import Callable
from datetime import datetime

from tributary.common import topics
from tributary.common.clock import utc_now
from tributary.common.kafka import DeliveryTracker, Encoder, ProducerLike, RecordCodec
from tributary.common.stage import ConsumerLike, Heartbeat, MessageLike, Stage, StopFlag
from tributary.validator.rules import validate

log = logging.getLogger(__name__)


class ValidatorStage(Stage):
    name = "validator"

    def __init__(
        self,
        consumer: ConsumerLike,
        producer: ProducerLike,
        raw_codec: RecordCodec,
        valid_codec: Encoder,
        stop: StopFlag,
        max_batch: int = 500,
        poll_timeout: float = 0.2,
        heartbeat: Heartbeat | None = None,
        now_fn: Callable[[], datetime] = utc_now,
    ) -> None:
        super().__init__(consumer, topics.RAW, max_batch, poll_timeout, stop, heartbeat)
        self.producer = producer
        self.raw_codec = raw_codec
        self.valid_codec = valid_codec
        self.now_fn = now_fn
        self.tracker = DeliveryTracker()
        self.accepted = 0
        self.rejected: Counter[str] = Counter()

    def handle(self, messages: list[MessageLike]) -> None:
        now = self.now_fn()
        for msg in messages:
            record = self.raw_codec.decode(msg.value())
            verdict = validate(record, now)
            if not verdict.valid:
                reason = verdict.reason or "unknown"
                self.rejected[reason] += 1
                log.warning(
                    "invalid transaction skipped (no DLQ until C2)",
                    extra={"transaction_id": record.get("transaction_id"), "reason": reason},
                )
                continue
            self.producer.produce(
                topics.VALID,
                value=self.valid_codec.encode(record),
                key=msg.key() or b"",
                on_delivery=self.tracker,
            )
            self.accepted += 1
        self.tracker.flush_and_check(self.producer)
