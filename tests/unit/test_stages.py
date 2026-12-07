"""Validator rules and the validator, enricher, scorer, sink and label-sink stages."""

from __future__ import annotations

import json
from datetime import timedelta
from typing import Any

import httpx
import pytest
from fakes import NOW, FakeConsumer, FakeMessage, FakeProducer, JsonCodec, make_transaction
from sqlalchemy.dialects import postgresql

from tributary.common import topics
from tributary.common.stage import StopFlag
from tributary.enricher.stage import FEATURES_VERSION, EnricherStage
from tributary.labels.stage import UPSERT_LABELS, LabelSinkStage, newest_per_transaction
from tributary.scorer.stage import ScorerStage, build_scored
from tributary.scoring.client import ModelClient
from tributary.sink.stage import INSERT_TRANSACTIONS, SinkStage, to_row
from tributary.validator.rules import validate

CODEC = JsonCodec()

# -- validator rules ------------------------------------------------------------------------------


def test_valid_transaction_passes() -> None:
    assert validate(make_transaction(), NOW).valid


@pytest.mark.parametrize(
    ("overrides", "reason_prefix"),
    [
        ({"type": "CRYPTO_WIRE"}, "type:"),
        ({"amount": -1.0}, "amount:"),
        ({"amount": float("inf")}, "amount:"),
        ({"amount": float("nan")}, "amount:"),
        ({"oldbalanceOrg": -0.01}, "oldbalanceOrg:"),
        ({"oldbalanceDest": -5.0}, "oldbalanceDest:"),
        ({"step": 0}, "step:"),
        ({"step": 744}, "step:"),
        ({"nameOrig": ""}, "nameOrig:"),
        ({"nameDest": "X" * 65}, "nameDest:"),
        ({"transaction_id": "not-a-uuid"}, "transaction_id:"),
        ({"transaction_id": "3f2b8c1e-9a4d-1e6f-8b7a-1c2d3e4f5a6b"}, "transaction_id:"),  # v1
        ({"schema_version": 2}, "schema_version:"),
        ({"event_time": NOW.replace(tzinfo=None)}, "event_time:"),
        ({"surprise": 1}, "surprise:"),
    ],
)
def test_invalid_transactions_name_the_rule(overrides: dict[str, Any], reason_prefix: str) -> None:
    verdict = validate(make_transaction(**overrides), NOW)
    assert not verdict.valid
    assert verdict.reason is not None and verdict.reason.startswith(reason_prefix)


def test_missing_field_is_invalid() -> None:
    record = make_transaction()
    del record["amount"]
    assert validate(record, NOW).reason == "amount:missing"


def test_event_time_future_tolerance() -> None:
    assert validate(make_transaction(event_time=NOW + timedelta(minutes=4)), NOW).valid
    late = validate(make_transaction(event_time=NOW + timedelta(minutes=6)), NOW)
    assert late.reason == "event_time:in_future"


# -- validator / enricher stages ------------------------------------------------------------------


def test_validator_forwards_valid_and_skips_invalid() -> None:
    good = make_transaction()
    bad = make_transaction(transaction_id="9b1c2d3e-4f5a-4b6c-8d7e-0f1a2b3c4d5e", amount=-1.0)
    consumer = FakeConsumer(
        [[FakeMessage(CODEC.encode(good), b"C1000042"), FakeMessage(CODEC.encode(bad))]]
    )
    producer = FakeProducer()
    from tributary.validator.stage import ValidatorStage

    stage = ValidatorStage(consumer, producer, CODEC, CODEC, StopFlag(), now_fn=lambda: NOW)
    stage.run_once()
    assert producer.messages == [(topics.VALID, b"C1000042", CODEC.encode(good))]
    assert stage.accepted == 1 and stage.rejected == {"amount:greater_than_equal": 1}
    assert consumer.commits == 1


def test_validator_does_not_commit_when_delivery_fails() -> None:
    consumer = FakeConsumer([[FakeMessage(CODEC.encode(make_transaction()))]])
    from tributary.validator.stage import ValidatorStage

    stage = ValidatorStage(
        consumer, FakeProducer(fail=True), CODEC, CODEC, StopFlag(), now_fn=lambda: NOW
    )
    with pytest.raises(RuntimeError):
        stage.run_once()
    assert consumer.commits == 0


def test_enricher_stub_adds_empty_features() -> None:
    tx = make_transaction()
    producer = FakeProducer()
    stage = EnricherStage(
        FakeConsumer([[FakeMessage(CODEC.encode(tx), b"C1000042")]]),
        producer,
        CODEC,
        CODEC,
        StopFlag(),
        now_fn=lambda: NOW,
    )
    stage.run_once()
    topic, key, value = producer.messages[0]
    assert topic == topics.ENRICHED and key == b"C1000042"
    assert CODEC.decode(value) == {
        "transaction": tx,
        "features": {},
        "features_version": FEATURES_VERSION,
        "enriched_at": NOW,
    }


# -- scorer ---------------------------------------------------------------------------------------


def _enriched(tx_id: str) -> dict[str, Any]:
    return {
        "transaction": make_transaction(transaction_id=tx_id),
        "features": {},
        "features_version": "stub-c1",
        "enriched_at": NOW,
    }


def _prediction(p: float) -> dict[str, Any]:
    return {
        "fraud_probability": p,
        "decision": "FRAUD" if p >= 0.5 else "LEGITIMATE",
        "threshold": 0.5,
        "model_version": "hgb-test",
    }


def test_scorer_scores_a_batch_in_order() -> None:
    ids = [f"3f2b8c1e-9a4d-4e6f-8b7a-1c2d3e4f5a6{i}" for i in range(3)]
    seen: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        seen.extend(body["transactions"])
        preds = [_prediction(0.1 * (i + 1)) for i in range(len(body["transactions"]))]
        return httpx.Response(200, json={"predictions": preds, "count": len(preds)})

    client = ModelClient("http://model", 6.0, 65_536, transport=httpx.MockTransport(handler))
    producer = FakeProducer()
    consumer = FakeConsumer([[FakeMessage(CODEC.encode(_enriched(i)), b"C1") for i in ids]])
    stage = ScorerStage(
        consumer, producer, CODEC, CODEC, client, "tributary", StopFlag(), now_fn=lambda: NOW
    )
    stage.run_once()
    # Only the seven contract fields are sent (extra="forbid" on the server).
    assert set(seen[0]) == {
        "step",
        "type",
        "amount",
        "nameOrig",
        "oldbalanceOrg",
        "nameDest",
        "oldbalanceDest",
    }
    scored = [CODEC.decode(v) for _, _, v in producer.messages]
    assert [s["transaction"]["transaction_id"] for s in scored] == ids
    assert [s["fraud_probability"] for s in scored] == pytest.approx([0.1, 0.2, 0.3])
    assert all(s["scored_by"] == "model" and s["model_backend"] == "tributary" for s in scored)
    assert consumer.commits == 1
    stage.close()
    assert consumer.closed


def test_scorer_does_not_commit_on_api_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, json={"status": 503})

    client = ModelClient("http://model", 6.0, 65_536, transport=httpx.MockTransport(handler))
    consumer = FakeConsumer([[FakeMessage(CODEC.encode(_enriched("x")))]])
    stage = ScorerStage(consumer, FakeProducer(), CODEC, CODEC, client, "tributary", StopFlag())
    with pytest.raises(Exception, match="503"):
        stage.run_once()
    assert consumer.commits == 0


def test_build_scored_copies_prediction_fields() -> None:
    scored = build_scored(_enriched("x"), _prediction(0.7), "sentinel", NOW)
    assert scored["decision"] == "FRAUD" and scored["threshold"] == 0.5
    assert scored["model_backend"] == "sentinel" and scored["scored_at"] == NOW
    assert scored["features_version"] == "stub-c1"


# -- sink / label sink ----------------------------------------------------------------------------


class FakeResult:
    def __init__(self, rows: list[Any]) -> None:
        self._rows = rows

    def all(self) -> list[Any]:
        return self._rows


class FakeConnection:
    def __init__(self, engine: FakeEngine) -> None:
        self.engine = engine

    def execute(self, statement: Any, rows: list[dict[str, Any]]) -> FakeResult:
        """Mimics ON CONFLICT DO NOTHING ... RETURNING: a key already stored, or seen earlier in
        the same statement, is skipped and not returned."""
        self.engine.executed.append((statement, rows))
        new = []
        for row in rows:
            key = row.get("transaction_id")
            if key not in self.engine.stored:
                self.engine.stored.add(str(key))
                new.append(row)
        return FakeResult(new)

    def __enter__(self) -> FakeConnection:
        return self

    def __exit__(self, *exc: object) -> None:
        if exc[0] is not None:
            self.engine.rolled_back = True


class FakeEngine:
    def __init__(self) -> None:
        self.executed: list[tuple[Any, list[dict[str, Any]]]] = []
        self.stored: set[str] = set()
        self.rolled_back = False

    def begin(self) -> FakeConnection:
        return FakeConnection(self)


def _scored(tx_id: str) -> dict[str, Any]:
    return build_scored(_enriched(tx_id), _prediction(0.2), "tributary", NOW)


def test_to_row_maps_every_column() -> None:
    row = to_row(_scored("3f2b8c1e-9a4d-4e6f-8b7a-1c2d3e4f5a6b"))
    assert row["name_orig"] == "C1000042" and row["oldbalance_dest"] == 0.0
    assert row["decision"] == "LEGITIMATE" and row["scored_at"] == NOW
    from tributary.db.models import transactions

    server_defaults = {"stored_at"}
    assert set(row) == {c.name for c in transactions.columns} - server_defaults


def test_sink_counts_duplicates_and_commits_after_db() -> None:
    engine = FakeEngine()
    messages = [FakeMessage(CODEC.encode(_scored(i))) for i in ("a", "b", "a")]
    consumer = FakeConsumer([messages])
    stage = SinkStage(consumer, engine, CODEC, StopFlag())  # type: ignore[arg-type]
    stage.run_once()
    assert stage.inserted == 2 and stage.duplicates == 1
    assert consumer.commits == 1


def test_sink_statement_is_idempotent_insert() -> None:
    sql = str(INSERT_TRANSACTIONS.compile(dialect=postgresql.dialect()))  # type: ignore[no-untyped-call]
    assert "ON CONFLICT (transaction_id) DO NOTHING" in sql
    assert "RETURNING transactions.transaction_id" in sql


def test_newest_label_wins_within_a_batch() -> None:
    old = {"transaction_id": "a", "is_fraud": False, "labelled_at": NOW}
    new = {"transaction_id": "a", "is_fraud": True, "labelled_at": NOW + timedelta(seconds=1)}
    other = {"transaction_id": "b", "is_fraud": False, "labelled_at": NOW}
    assert newest_per_transaction([new, old, other]) == [new, other]


def test_label_upsert_only_replaces_older_labels() -> None:
    sql = str(UPSERT_LABELS.compile(dialect=postgresql.dialect()))  # type: ignore[no-untyped-call]
    assert "ON CONFLICT (transaction_id) DO UPDATE" in sql
    assert "WHERE labels.labelled_at < excluded.labelled_at" in sql


def test_label_sink_writes_and_commits() -> None:
    engine = FakeEngine()
    label = {"transaction_id": "a", "is_fraud": True, "labelled_at": NOW}
    consumer = FakeConsumer([[FakeMessage(CODEC.encode(label))]])
    stage = LabelSinkStage(consumer, engine, CODEC, StopFlag())  # type: ignore[arg-type]
    stage.run_once()
    assert engine.executed[0][1] == [label] and stage.written == 1
    assert consumer.commits == 1
