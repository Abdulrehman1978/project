"""Topics, schemas, Kafka helpers, the stage loop, health check and logging."""

from __future__ import annotations

import io
import json
import logging
from concurrent.futures import Future
from pathlib import Path
from typing import Any

import fastavro
import pytest
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.cimpl import NewTopic
from fakes import (
    NOW,
    SCHEMA_DIR,
    FakeConsumer,
    FakeError,
    FakeMessage,
    FakeProducer,
    make_transaction,
)

from tributary.common import health, schemas, topics
from tributary.common.config import Settings
from tributary.common.kafka import DeliveryTracker, consumer_config, key_str, producer_config
from tributary.common.logging import JsonFormatter, configure_logging
from tributary.common.stage import Heartbeat, MessageLike, Stage, StopFlag

# -- topics ---------------------------------------------------------------------------------------


def test_topic_table_matches_spec() -> None:
    by_name = {t.name: t for t in topics.TOPICS}
    assert {n: t.partitions for n, t in by_name.items()} == {
        "tx.raw": 6,
        "tx.valid": 6,
        "tx.enriched": 6,
        "tx.scored": 6,
        "tx.retry.5s": 3,
        "tx.retry.1m": 3,
        "tx.dlq": 3,
        "tx.labels": 3,
        "tx.alerts": 3,
    }
    assert by_name["tx.dlq"].retention_ms == 30 * topics.DAY_MS
    assert by_name["tx.raw"].retention_ms == 7 * topics.DAY_MS


class _Partitions:
    def __init__(self, n: int) -> None:
        self.partitions = dict.fromkeys(range(n))


class FakeAdmin:
    def __init__(self, existing: dict[str, int]) -> None:
        self.existing = existing
        self.requested: list[NewTopic] = []

    def create_topics(self, new_topics: list[NewTopic], **kwargs: Any) -> dict[str, Future[Any]]:
        self.requested = new_topics
        futures: dict[str, Future[Any]] = {}
        for nt in new_topics:
            future: Future[Any] = Future()
            if nt.topic in self.existing:
                future.set_exception(KafkaException(KafkaError(KafkaError.TOPIC_ALREADY_EXISTS)))
            else:
                self.existing[nt.topic] = nt.num_partitions
                future.set_result(None)
            futures[nt.topic] = future
        return futures

    def list_topics(self, topic: str | None = None, timeout: float = -1) -> Any:
        class _Meta:
            topics = {name: _Partitions(n) for name, n in self.existing.items()}

        return _Meta()


def test_create_topics_is_idempotent() -> None:
    admin = FakeAdmin({"tx.raw": 6})
    created = topics.create_topics(admin)
    assert "tx.raw" not in created and len(created) == len(topics.TOPICS) - 1
    assert admin.requested[0].config == {"retention.ms": str(7 * topics.DAY_MS)}
    assert topics.create_topics(admin) == []


def test_create_topics_rejects_wrong_partition_count() -> None:
    with pytest.raises(RuntimeError, match="expected 6"):
        topics.create_topics(FakeAdmin({"tx.raw": 3}))


def test_create_topics_raises_other_errors() -> None:
    class Broken(FakeAdmin):
        def create_topics(
            self, new_topics: list[NewTopic], **kwargs: Any
        ) -> dict[str, Future[Any]]:
            future: Future[Any] = Future()
            future.set_exception(
                KafkaException(KafkaError(KafkaError.CLUSTER_AUTHORIZATION_FAILED))
            )
            return {"tx.raw": future}

    with pytest.raises(KafkaException):
        topics.create_topics(Broken({}))


# -- schemas --------------------------------------------------------------------------------------


@pytest.mark.parametrize("filename", sorted(set(schemas.TOPIC_SCHEMAS.values())))
def test_schema_files_are_valid_avro(filename: str) -> None:
    fastavro.parse_schema(schemas.load_parsed(SCHEMA_DIR, filename))


@pytest.mark.parametrize("filename", [schemas.ENRICHED, schemas.SCORED])
def test_embedded_transaction_matches_transaction_schema(filename: str) -> None:
    standalone = schemas.load_parsed(SCHEMA_DIR, schemas.TRANSACTION)
    embedded = schemas.load_parsed(SCHEMA_DIR, filename)["fields"][0]["type"]
    assert embedded == standalone


def _roundtrip(filename: str, record: dict[str, Any]) -> dict[str, Any]:
    parsed = fastavro.parse_schema(schemas.load_parsed(SCHEMA_DIR, filename))
    buffer = io.BytesIO()
    fastavro.schemaless_writer(buffer, parsed, record)
    buffer.seek(0)
    result: dict[str, Any] = fastavro.schemaless_reader(buffer, parsed, parsed)  # type: ignore[assignment]
    return result


def test_records_roundtrip_through_avro() -> None:
    tx = make_transaction()
    assert _roundtrip(schemas.TRANSACTION, tx) == tx
    scored = {
        "transaction": tx,
        "features": {"tx_count_1h": 3.0, "seconds_since_last_tx": None},
        "features_version": "stub-c1",
        "enriched_at": NOW,
        "fraud_probability": 0.9,
        "decision": "FRAUD",
        "threshold": 0.5,
        "scored_by": "model",
        "model_backend": "tributary",
        "model_version": "hgb-1",
        "scored_at": NOW,
    }
    assert _roundtrip(schemas.SCORED, scored) == scored
    label = {"transaction_id": tx["transaction_id"], "is_fraud": True, "labelled_at": NOW}
    assert _roundtrip(schemas.LABEL, label) == label


def test_unknown_type_is_not_rejected_by_the_schema() -> None:
    """`type` is a string, not an enum, so junk reaches the validator (AGENTS.md 6.1)."""
    tx = make_transaction(type="CRYPTO_WIRE")
    assert _roundtrip(schemas.TRANSACTION, tx)["type"] == "CRYPTO_WIRE"


def test_register_all_registers_each_topic_subject() -> None:
    class FakeRegistry:
        def __init__(self) -> None:
            self.subjects: list[str] = []

        def register_schema(self, subject_name: str, schema: Any) -> int:
            self.subjects.append(subject_name)
            assert schema.schema_type == "AVRO"
            return len(self.subjects)

    registry = FakeRegistry()
    ids = schemas.register_all(registry, SCHEMA_DIR)
    assert set(ids) == {f"{t}-value" for t in schemas.TOPIC_SCHEMAS}
    assert schemas.subject_for("tx.raw") == "tx.raw-value"


# -- kafka helpers --------------------------------------------------------------------------------


def test_client_configs_follow_adr_0001() -> None:
    settings = Settings(_env_file=None)
    producer = producer_config(settings, "gen")
    assert producer["enable.idempotence"] is True and producer["acks"] == "all"
    consumer = consumer_config(settings, "validator")
    assert consumer["enable.auto.commit"] is False
    assert consumer["group.id"] == "validator"
    assert consumer["auto.offset.reset"] == "earliest"
    assert key_str("C1") == b"C1"


def test_delivery_tracker() -> None:
    tracker = DeliveryTracker()
    producer = FakeProducer()
    producer.produce("t", b"v", b"k", on_delivery=tracker)
    tracker.flush_and_check(producer)
    assert tracker.delivered == 1

    failing = FakeProducer(fail=True)
    failing.produce("t", b"v", b"k", on_delivery=tracker)
    with pytest.raises(RuntimeError, match="1 messages failed"):
        tracker.flush_and_check(failing)
    assert tracker.errors == []  # reset after reporting

    with pytest.raises(RuntimeError, match="in flight"):
        tracker.flush_and_check(FakeProducer(stuck=2))


# -- stage loop -----------------------------------------------------------------------------------


class RecordingStage(Stage):
    name = "test"

    def __init__(self, consumer: FakeConsumer, fail: bool = False) -> None:
        super().__init__(consumer, "tx.raw", 10, 0.01, StopFlag())
        self.handled: list[list[bytes | None]] = []
        self.fail = fail

    def handle(self, messages: list[MessageLike]) -> None:
        if self.fail:
            raise RuntimeError("downstream failed")
        self.handled.append([m.value() for m in messages])


def test_commit_happens_only_after_handle() -> None:
    consumer = FakeConsumer([[FakeMessage(b"a"), FakeMessage(b"b")]])
    stage = RecordingStage(consumer)
    assert stage.run_once() == 2
    assert stage.handled == [[b"a", b"b"]] and consumer.commits == 1
    assert stage.run_once() == 0 and consumer.commits == 1  # nothing consumed, nothing committed


def test_no_commit_when_handle_fails() -> None:
    consumer = FakeConsumer([[FakeMessage(b"a")]])
    with pytest.raises(RuntimeError):
        RecordingStage(consumer, fail=True).run_once()
    assert consumer.commits == 0


def test_error_messages_skipped_and_fatal_errors_raise() -> None:
    consumer = FakeConsumer([[FakeMessage(None, error=FakeError(False)), FakeMessage(b"ok")]])
    stage = RecordingStage(consumer)
    stage.run_once()
    assert stage.handled == [[b"ok"]]
    fatal = FakeConsumer([[FakeMessage(None, error=FakeError(True))]])
    with pytest.raises(RuntimeError, match="fatal"):
        RecordingStage(fatal).run_once()


def test_run_subscribes_and_closes_on_stop() -> None:
    consumer = FakeConsumer([[FakeMessage(b"a")]])
    stage = RecordingStage(consumer)

    def stop_after_first(self: Stage = stage) -> bool:
        return self.messages >= 1

    stage.stop.is_set = stop_after_first  # type: ignore[method-assign]
    stage.run()
    assert consumer.subscribed == ["tx.raw"] and consumer.closed
    assert stage.batches == 1


def test_stop_flag() -> None:
    flag = StopFlag()
    assert not flag.is_set()
    flag.set()
    assert flag.is_set()


def test_heartbeat_and_health(tmp_path: Path) -> None:
    path = tmp_path / "hb"
    Heartbeat(str(path)).beat()
    Heartbeat(None).beat()  # no file configured: no-op
    assert health.is_fresh(path, max_age=60)
    written = float(path.read_text())
    assert not health.is_fresh(path, max_age=60, now=written + 61)
    # Regression (CI, 2026-12-07): a check right after the write can see a slightly negative age.
    assert health.is_fresh(path, max_age=60, now=written - 0.0004)
    assert not health.is_fresh(path, max_age=60, now=written - 5.0)
    assert not health.is_fresh(tmp_path / "missing", max_age=60)
    assert health.main([str(path), "60"]) == 0
    assert health.main([str(tmp_path / "missing"), "60"]) == 1
    assert health.main([]) == 2


# -- logging --------------------------------------------------------------------------------------


def test_json_log_lines_carry_stage_and_extra() -> None:
    record = logging.makeLogRecord(
        {"msg": "hello %s", "args": ("world",), "levelname": "INFO", "transaction_id": "abc"}
    )
    line = json.loads(JsonFormatter("validator").format(record))
    assert line["stage"] == "validator" and line["msg"] == "hello world"
    assert line["transaction_id"] == "abc"


def test_configure_logging_installs_one_json_handler() -> None:
    configure_logging("sink", "DEBUG")
    root = logging.getLogger()
    assert len(root.handlers) == 1
    assert isinstance(root.handlers[0].formatter, JsonFormatter)
    assert root.level == logging.DEBUG
