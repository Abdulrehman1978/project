"""Process entry points for the generator: `tributary generator produce|serve`."""

from __future__ import annotations

import json
import logging
import sys
import threading
from pathlib import Path

import uvicorn
from confluent_kafka import Producer

from tributary.common import schemas, topics
from tributary.common.config import Settings
from tributary.common.kafka import AvroCodec, producer_config, registry_client
from tributary.generator.control import create_control_app
from tributary.generator.core import TributaryGenerator
from tributary.generator.producer import GeneratorProducer, Pattern, RunControl, produce_count

log = logging.getLogger(__name__)


def _build(
    settings: Settings, seed: int, pool_size: int, mean_gap: float, label_delay: float
) -> tuple[TributaryGenerator, GeneratorProducer]:
    registry = registry_client(settings)
    tx_codec = AvroCodec(
        registry, schemas.load_schema(settings.schema_dir, schemas.TRANSACTION), topics.RAW
    )
    label_codec = AvroCodec(
        registry, schemas.load_schema(settings.schema_dir, schemas.LABEL), topics.LABELS
    )
    producer = Producer(producer_config(settings, "generator"))
    generator = TributaryGenerator(seed=seed, pool_size=pool_size, mean_gap_seconds=mean_gap)
    return generator, GeneratorProducer(producer, tx_codec, label_codec, label_delay)


def produce(
    settings: Settings,
    count: int,
    rate: float,
    pattern: Pattern,
    seed: int,
    pool_size: int,
    mean_gap: float,
    label_delay: float,
    ids_out: str | None,
) -> int:
    generator, sender = _build(settings, seed, pool_size, mean_gap, label_delay)
    control = RunControl(rate=rate, pattern=pattern)
    ids = produce_count(generator, sender, count, control)
    sender.finish()
    if ids_out:
        Path(ids_out).parent.mkdir(parents=True, exist_ok=True)
        Path(ids_out).write_text("\n".join(ids) + "\n", encoding="utf-8")
    summary = {
        "produced": sender.sent,
        "labels": sender.labels_sent,
        "fraud": sender.fraud_sent,
        "by_source": generator.counts,
        "seed": seed,
        "rate": rate,
        "ids_out": ids_out,
    }
    print(json.dumps(summary), file=sys.stdout, flush=True)
    return 0


def serve(
    settings: Settings,
    rate: float,
    pattern: Pattern,
    seed: int,
    pool_size: int,
    mean_gap: float,
    label_delay: float,
    port: int,
) -> int:
    generator, sender = _build(settings, seed, pool_size, mean_gap, label_delay)
    control = RunControl(rate=rate, pattern=pattern)
    lock = threading.Lock()
    stop = threading.Event()

    def loop() -> None:
        produce_count(
            generator,
            sender,
            sys.maxsize,
            control,
            should_stop=stop.is_set,
            generator_lock=lock,
            collect_ids=False,
        )

    worker = threading.Thread(target=loop, name="generator", daemon=True)
    worker.start()
    app = create_control_app(control, generator, sender, lock)
    try:
        uvicorn.run(app, host="0.0.0.0", port=port, log_config=None, access_log=False)  # noqa: S104
    finally:
        stop.set()
        worker.join(timeout=10)
        sender.finish(timeout=30)
    return 0
