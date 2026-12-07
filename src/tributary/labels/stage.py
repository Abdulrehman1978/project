"""Label sink: upsert delayed labels, newest `labelled_at` wins.

Idempotent: replaying the same label changes nothing; a later correction (newer `labelled_at`)
replaces an older label. Duplicates inside one batch are collapsed first, because Postgres
refuses to update the same row twice in one `INSERT ... ON CONFLICT DO UPDATE`.
"""

from __future__ import annotations

from typing import Any

from sqlalchemy import Engine
from sqlalchemy.dialects.postgresql import insert

from tributary.common import topics
from tributary.common.kafka import RecordCodec
from tributary.common.stage import ConsumerLike, Heartbeat, MessageLike, Stage, StopFlag
from tributary.db.models import labels

_insert = insert(labels)
UPSERT_LABELS = _insert.on_conflict_do_update(
    index_elements=[labels.c.transaction_id],
    set_={"is_fraud": _insert.excluded.is_fraud, "labelled_at": _insert.excluded.labelled_at},
    where=labels.c.labelled_at < _insert.excluded.labelled_at,
)


def newest_per_transaction(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    newest: dict[str, dict[str, Any]] = {}
    for record in records:
        current = newest.get(record["transaction_id"])
        if current is None or record["labelled_at"] > current["labelled_at"]:
            newest[record["transaction_id"]] = record
    return [
        {
            "transaction_id": r["transaction_id"],
            "is_fraud": r["is_fraud"],
            "labelled_at": r["labelled_at"],
        }
        for r in newest.values()
    ]


class LabelSinkStage(Stage):
    name = "label-sink"

    def __init__(
        self,
        consumer: ConsumerLike,
        engine: Engine,
        label_codec: RecordCodec,
        stop: StopFlag,
        max_batch: int = 500,
        poll_timeout: float = 0.2,
        heartbeat: Heartbeat | None = None,
    ) -> None:
        super().__init__(consumer, topics.LABELS, max_batch, poll_timeout, stop, heartbeat)
        self.engine = engine
        self.label_codec = label_codec
        self.written = 0

    def handle(self, messages: list[MessageLike]) -> None:
        rows = newest_per_transaction([self.label_codec.decode(m.value()) for m in messages])
        with self.engine.begin() as conn:
            conn.execute(UPSERT_LABELS, rows)
        self.written += len(rows)
