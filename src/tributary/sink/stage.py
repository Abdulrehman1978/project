"""Sink stage: idempotent batch insert, then offset commit (ADR-0001).

`INSERT ... ON CONFLICT (transaction_id) DO NOTHING` makes a re-delivered message harmless: the
primary key is the real duplicate guarantee. Offsets are committed by the base loop only after the
database transaction has committed.
"""

from __future__ import annotations

import logging
from typing import Any

from sqlalchemy import Engine
from sqlalchemy.dialects.postgresql import insert

from tributary.common import topics
from tributary.common.kafka import RecordCodec
from tributary.common.stage import ConsumerLike, Heartbeat, MessageLike, Stage, StopFlag
from tributary.db.models import transactions

log = logging.getLogger(__name__)


def to_row(scored: dict[str, Any]) -> dict[str, Any]:
    tx = scored["transaction"]
    return {
        "transaction_id": tx["transaction_id"],
        "step": tx["step"],
        "type": tx["type"],
        "amount": tx["amount"],
        "name_orig": tx["nameOrig"],
        "oldbalance_org": tx["oldbalanceOrg"],
        "name_dest": tx["nameDest"],
        "oldbalance_dest": tx["oldbalanceDest"],
        "features": scored["features"],
        "features_version": scored["features_version"],
        "fraud_probability": scored["fraud_probability"],
        "decision": scored["decision"],
        "threshold": scored["threshold"],
        "scored_by": scored["scored_by"],
        "model_backend": scored["model_backend"],
        "model_version": scored["model_version"],
        "event_time": tx["event_time"],
        "produced_at": tx["produced_at"],
        "enriched_at": scored["enriched_at"],
        "scored_at": scored["scored_at"],
    }


INSERT_TRANSACTIONS = (
    insert(transactions)
    .on_conflict_do_nothing(index_elements=[transactions.c.transaction_id])
    .returning(transactions.c.transaction_id)
)


class SinkStage(Stage):
    name = "sink"

    def __init__(
        self,
        consumer: ConsumerLike,
        engine: Engine,
        scored_codec: RecordCodec,
        stop: StopFlag,
        max_batch: int = 500,
        poll_timeout: float = 0.2,
        heartbeat: Heartbeat | None = None,
    ) -> None:
        super().__init__(consumer, topics.SCORED, max_batch, poll_timeout, stop, heartbeat)
        self.engine = engine
        self.scored_codec = scored_codec
        self.inserted = 0
        self.duplicates = 0

    def handle(self, messages: list[MessageLike]) -> None:
        rows = [to_row(self.scored_codec.decode(m.value())) for m in messages]
        with self.engine.begin() as conn:
            inserted = len(conn.execute(INSERT_TRANSACTIONS, rows).all())
        self.inserted += inserted
        self.duplicates += len(rows) - inserted
        if inserted < len(rows):
            log.info("duplicates ignored", extra={"duplicates": len(rows) - inserted})
