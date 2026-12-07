"""Scorer stage.

C1 behavior: each consumed micro-batch (up to `scorer_batch_size`, default 100, or what arrived
within `poll_timeout`, default 200 ms) is sent as one `POST /v1/predict:batch`. Predictions are
mapped back to transactions by position. **Known gaps until C3:** any API error stops the stage
(no retries, circuit breaker, rules fallback or 422 bisection yet), and an oversized batch is an
error instead of being split. Listed in docs/KNOWN_LIMITATIONS.md.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from datetime import datetime
from typing import Any

from tributary.common import topics
from tributary.common.clock import utc_now
from tributary.common.config import ModelBackend
from tributary.common.kafka import DeliveryTracker, Encoder, ProducerLike, RecordCodec
from tributary.common.stage import ConsumerLike, Heartbeat, MessageLike, Stage, StopFlag
from tributary.scoring.client import ModelClient, contract_payload

log = logging.getLogger(__name__)


class ScorerStage(Stage):
    name = "scorer"

    def __init__(
        self,
        consumer: ConsumerLike,
        producer: ProducerLike,
        enriched_codec: RecordCodec,
        scored_codec: Encoder,
        client: ModelClient,
        model_backend: ModelBackend,
        stop: StopFlag,
        max_batch: int = 100,
        poll_timeout: float = 0.2,
        heartbeat: Heartbeat | None = None,
        now_fn: Callable[[], datetime] = utc_now,
    ) -> None:
        super().__init__(consumer, topics.ENRICHED, max_batch, poll_timeout, stop, heartbeat)
        self.producer = producer
        self.enriched_codec = enriched_codec
        self.scored_codec = scored_codec
        self.client = client
        self.model_backend = model_backend
        self.now_fn = now_fn
        self.tracker = DeliveryTracker()
        self._loop = asyncio.new_event_loop()

    def handle(self, messages: list[MessageLike]) -> None:
        enriched = [self.enriched_codec.decode(m.value()) for m in messages]
        payload = [contract_payload(e["transaction"]) for e in enriched]
        predictions = self._loop.run_until_complete(self.client.predict_batch(payload))
        scored_at = self.now_fn()
        for msg, record, prediction in zip(messages, enriched, predictions, strict=True):
            scored = build_scored(record, prediction, self.model_backend, scored_at)
            self.producer.produce(
                topics.SCORED,
                value=self.scored_codec.encode(scored),
                key=msg.key() or b"",
                on_delivery=self.tracker,
            )
        self.tracker.flush_and_check(self.producer)

    def close(self) -> None:
        try:
            self._loop.run_until_complete(self.client.aclose())
        finally:
            self._loop.close()
            super().close()


def build_scored(
    enriched: dict[str, Any],
    prediction: dict[str, Any],
    model_backend: ModelBackend,
    scored_at: datetime,
) -> dict[str, Any]:
    return {
        **enriched,
        "fraud_probability": float(prediction["fraud_probability"]),
        "decision": str(prediction["decision"]),
        "threshold": float(prediction["threshold"]),
        "scored_by": "model",
        "model_backend": model_backend,
        "model_version": str(prediction["model_version"]),
        "scored_at": scored_at,
    }
