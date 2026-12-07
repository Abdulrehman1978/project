"""`tributary` command: one entry point for every service and admin task.

tributary init                        create topics + register schemas (idempotent)
tributary db upgrade|check            Alembic migrations
tributary generator produce|serve     generate PaySim traffic
tributary model-service               serve the model API
tributary model train                 train the baseline model into models/
tributary validator|enricher|scorer|sink|label-sink
"""

from __future__ import annotations

import argparse
import asyncio
import logging
from collections.abc import Sequence

from tributary.common.config import Settings
from tributary.common.logging import configure_logging

log = logging.getLogger("tributary")

STAGES = ("validator", "enricher", "scorer", "sink", "label-sink")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="tributary")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init", help="create topics and register schemas")

    db = sub.add_parser("db", help="database migrations")
    db.add_argument("action", choices=["upgrade", "check"])

    gen = sub.add_parser("generator", help="PaySim traffic generator")
    gen.add_argument("mode", choices=["produce", "serve"])
    gen.add_argument("--count", type=int, default=1_000, help="events to send (produce mode)")
    gen.add_argument("--rate", type=float, default=100.0, help="events/s (serve: 0 = paused)")
    gen.add_argument("--pattern", choices=["steady", "spike", "diurnal"], default="steady")
    gen.add_argument("--seed", type=int, default=42)
    gen.add_argument("--pool-size", type=int, default=5_000)
    gen.add_argument("--mean-gap", type=float, default=60.0, help="mean simulated seconds/event")
    gen.add_argument("--label-delay", type=float, default=10.0, help="real seconds before label")
    gen.add_argument("--ids-out", default=None, help="file to write produced transaction ids")
    gen.add_argument("--port", type=int, default=8100)

    sub.add_parser("model-service", help="serve the model API")

    model = sub.add_parser("model", help="model tasks")
    model.add_argument("action", choices=["train"])
    model.add_argument("--rows", type=int, default=200_000)
    model.add_argument("--seed", type=int, default=42)
    model.add_argument("--out", default="models")

    for name in STAGES:
        sub.add_parser(name, help=f"run the {name} stage")
    return parser


def _run_stage(name: str, settings: Settings) -> int:
    from confluent_kafka import Consumer, Producer
    from sqlalchemy import create_engine

    from tributary.common import schemas, topics
    from tributary.common.kafka import (
        AvroCodec,
        consumer_config,
        producer_config,
        registry_client,
    )
    from tributary.common.stage import Heartbeat, Stage, StopFlag

    registry = registry_client(settings)

    def codec(filename: str, topic: str) -> AvroCodec:
        return AvroCodec(registry, schemas.load_schema(settings.schema_dir, filename), topic)

    stop = StopFlag()
    stop.install_signal_handlers()
    heartbeat = Heartbeat(settings.heartbeat_file)
    consumer = Consumer(consumer_config(settings, name))
    batch, poll = settings.stage_batch_size, settings.poll_timeout_seconds
    stage: Stage

    if name == "validator":
        from tributary.validator.stage import ValidatorStage

        stage = ValidatorStage(
            consumer,
            Producer(producer_config(settings, name)),
            codec(schemas.TRANSACTION, topics.RAW),
            codec(schemas.TRANSACTION, topics.VALID),
            stop,
            batch,
            poll,
            heartbeat,
        )
    elif name == "enricher":
        from tributary.enricher.stage import EnricherStage

        stage = EnricherStage(
            consumer,
            Producer(producer_config(settings, name)),
            codec(schemas.TRANSACTION, topics.VALID),
            codec(schemas.ENRICHED, topics.ENRICHED),
            stop,
            batch,
            poll,
            heartbeat,
        )
    elif name == "scorer":
        from tributary.scorer.stage import ScorerStage
        from tributary.scoring.client import ModelClient

        client = ModelClient(
            settings.model_url, settings.model_timeout_seconds, settings.model_max_request_bytes
        )
        info = asyncio.run(_model_info(settings))
        log.info("model API", extra={"model_url": settings.model_url, "model": info})
        stage = ScorerStage(
            consumer,
            Producer(producer_config(settings, name)),
            codec(schemas.ENRICHED, topics.ENRICHED),
            codec(schemas.SCORED, topics.SCORED),
            client,
            settings.model_backend,
            stop,
            settings.scorer_batch_size,
            poll,
            heartbeat,
        )
    elif name in ("sink", "label-sink"):
        engine = create_engine(settings.sqlalchemy_url(), pool_pre_ping=True)
        if name == "sink":
            from tributary.sink.stage import SinkStage

            stage = SinkStage(
                consumer, engine, codec(schemas.SCORED, topics.SCORED), stop, batch, poll, heartbeat
            )
        else:
            from tributary.labels.stage import LabelSinkStage

            stage = LabelSinkStage(
                consumer, engine, codec(schemas.LABEL, topics.LABELS), stop, batch, poll, heartbeat
            )
    else:  # pragma: no cover - argparse restricts the choices
        raise ValueError(name)

    stage.run()
    return 0


async def _model_info(settings: Settings) -> dict[str, object]:
    """Log the model at start-up (contract: GET /v1/model). Fails fast if the API is down."""
    from tributary.scoring.client import ModelClient

    client = ModelClient(
        settings.model_url, settings.model_timeout_seconds, settings.model_max_request_bytes
    )
    try:
        return await client.model_info()
    finally:
        await client.aclose()


def _init(settings: Settings) -> int:
    from confluent_kafka.admin import AdminClient

    from tributary.common import schemas, topics
    from tributary.common.kafka import registry_client

    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    created = topics.create_topics(admin)
    ids = schemas.register_all(registry_client(settings), settings.schema_dir)
    log.info("init done", extra={"topics_created": created, "schema_ids": ids})
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    settings = Settings()
    configure_logging(args.command, settings.log_level)

    if args.command == "init":
        return _init(settings)
    if args.command == "db":
        from tributary.db import migrate

        if args.action == "upgrade":
            migrate.upgrade(settings)
        else:
            migrate.check(settings)
        return 0
    if args.command == "generator":
        from tributary.generator import main as generator_main

        if args.mode == "produce":
            return generator_main.produce(
                settings,
                args.count,
                args.rate,
                args.pattern,
                args.seed,
                args.pool_size,
                args.mean_gap,
                args.label_delay,
                args.ids_out,
            )
        return generator_main.serve(
            settings,
            args.rate,
            args.pattern,
            args.seed,
            args.pool_size,
            args.mean_gap,
            args.label_delay,
            args.port,
        )
    if args.command == "model-service":
        from tributary.model_service.main import serve

        serve()
        return 0
    if args.command == "model":
        from tributary.model_service.train import train

        card = train(rows=args.rows, seed=args.seed, out_dir=args.out)
        log.info("model trained", extra={"card": card})
        return 0
    return _run_stage(args.command, settings)


if __name__ == "__main__":
    raise SystemExit(main())
