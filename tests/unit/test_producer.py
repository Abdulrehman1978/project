"""Generator → Kafka sending, delayed labels, pacing, and the control API."""

from __future__ import annotations

import threading
from datetime import UTC, datetime

import pytest
from fakes import FakeProducer, JsonCodec
from fastapi.testclient import TestClient

from tributary.common import topics
from tributary.generator.control import create_control_app
from tributary.generator.core import TributaryGenerator
from tributary.generator.producer import GeneratorProducer, RunControl, produce_count

WALL = datetime(2026, 12, 7, 12, 0, tzinfo=UTC)


class FakeClock:
    def __init__(self) -> None:
        self.t = 0.0

    def monotonic(self) -> float:
        return self.t

    def sleep(self, seconds: float) -> None:
        self.t += max(0.0, seconds)


def _setup(
    delay: float = 10.0, fail: bool = False
) -> tuple[TributaryGenerator, GeneratorProducer, FakeProducer, FakeClock]:
    clock = FakeClock()
    producer = FakeProducer(fail=fail)
    sender = GeneratorProducer(
        producer, JsonCodec(), JsonCodec(), delay, monotonic=clock.monotonic, wall=lambda: WALL
    )
    generator = TributaryGenerator(seed=1, pool_size=50, start=WALL, now_fn=lambda: WALL)
    return generator, sender, producer, clock


def test_send_publishes_to_raw_keyed_by_account_with_produced_at() -> None:
    generator, sender, producer, _ = _setup()
    record = sender.send(generator.next_event())
    topic, key, value = producer.messages[0]
    assert topic == topics.RAW
    assert key == record["nameOrig"].encode()
    decoded = JsonCodec().decode(value)
    assert decoded["produced_at"] == WALL
    assert decoded["transaction_id"] == record["transaction_id"]


def test_labels_wait_for_the_delay() -> None:
    generator, sender, producer, clock = _setup(delay=10.0)
    record = sender.send(generator.next_event())
    assert sender.pump_labels() == 0
    assert sender.labels_pending == 1
    clock.t = 10.0
    assert sender.pump_labels() == 1
    topic, key, value = producer.messages[-1]
    assert topic == topics.LABELS
    assert key == record["transaction_id"].encode()
    label = JsonCodec().decode(value)
    assert set(label) == {"transaction_id", "is_fraud", "labelled_at"}
    assert sender.labels_sent == 1


def test_finish_waits_then_publishes_and_confirms_delivery() -> None:
    generator, sender, producer, clock = _setup(delay=5.0)
    for _ in range(3):
        sender.send(generator.next_event())
    sender.finish(sleep=clock.sleep)
    assert clock.t == pytest.approx(5.0)
    assert producer.topics().count(topics.LABELS) == 3
    assert sender.sent == 3 and sender.labels_pending == 0


def test_finish_raises_on_failed_delivery() -> None:
    generator, sender, _, clock = _setup(fail=True)
    sender.send(generator.next_event())
    with pytest.raises(RuntimeError, match="failed delivery"):
        sender.finish(sleep=clock.sleep)


def test_produce_count_paces_to_the_rate() -> None:
    generator, sender, _, clock = _setup()
    ids = produce_count(
        generator,
        sender,
        50,
        RunControl(rate=10.0),
        sleep=clock.sleep,
        monotonic=clock.monotonic,
    )
    assert len(ids) == 50 == len(set(ids))
    assert clock.t == pytest.approx(4.9)  # 50 events at 10/s: the last one at t = 4.9 s


def test_produce_count_stops_on_request_and_can_skip_ids() -> None:
    generator, sender, _, clock = _setup()
    calls = {"n": 0}

    def stop_after_five() -> bool:
        calls["n"] += 1
        return calls["n"] > 5

    ids = produce_count(
        generator,
        sender,
        1_000,
        RunControl(rate=100.0),
        should_stop=stop_after_five,
        sleep=clock.sleep,
        monotonic=clock.monotonic,
        collect_ids=False,
    )
    assert ids == [] and sender.sent == 5


def test_paused_generator_sends_nothing() -> None:
    generator, sender, _, clock = _setup()
    calls = {"n": 0}

    def stop_soon() -> bool:
        calls["n"] += 1
        return calls["n"] > 3

    produce_count(
        generator,
        sender,
        10,
        RunControl(rate=0.0),
        should_stop=stop_soon,
        sleep=clock.sleep,
        monotonic=clock.monotonic,
    )
    assert sender.sent == 0


def test_run_control_validates() -> None:
    control = RunControl()
    control.update(rate=5.0, pattern="spike")
    assert control.snapshot() == (5.0, "spike")
    with pytest.raises(ValueError):
        control.update(rate=-1.0)


def test_control_api() -> None:
    generator, sender, _, _ = _setup()
    control = RunControl(rate=0.0)
    client = TestClient(create_control_app(control, generator, sender, threading.Lock()))

    assert client.get("/healthz").json() == {"status": "ok"}
    status = client.get("/status").json()
    assert status["paused"] is True and status["sent"] == 0

    assert client.post("/control", json={"rate": 25, "pattern": "diurnal"}).json()["rate"] == 25
    assert control.snapshot() == (25, "diurnal")
    assert client.post("/control", json={"rate": -1}).status_code == 422
    assert client.post("/control", json={"speed": 1}).status_code == 422

    drift = client.post("/drift", json={"drift_type": "covariate_shift", "amount_multiplier": 3})
    assert drift.status_code == 200
    assert generator.paysim.drift.covariate_shift is True
    assert drift.json()["status"]["drift"]["amount_multiplier"] == 3

    client.post("/drift/reset")
    assert generator.paysim.drift.covariate_shift is False
