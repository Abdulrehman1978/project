"""Small HTTP control API for a running generator (AGENTS.md section 8.1), on port 8100.

GET  /healthz          liveness
GET  /status           rate, pattern, counters, drift state
POST /control          {"rate": 50, "pattern": "spike"}  (rate 0 pauses)
POST /drift            {"drift_type": "covariate_shift", "amount_multiplier": 12}
POST /drift/reset
"""

from __future__ import annotations

import threading
from dataclasses import asdict
from typing import Any, Literal

from fastapi import FastAPI
from pydantic import BaseModel, ConfigDict, Field

from tributary.generator.core import TributaryGenerator
from tributary.generator.producer import GeneratorProducer, Pattern, RunControl


class ControlRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    rate: float | None = Field(default=None, ge=0, le=10_000)
    pattern: Pattern | None = None


class DriftRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    drift_type: Literal["covariate_shift", "new_category_rate", "concept_drift"]
    amount_multiplier: float = Field(default=12.0, gt=0, le=1_000)
    new_category_rate: float = Field(default=0.25, ge=0, le=1)
    emit_unseen_literal: bool = False


def create_control_app(
    control: RunControl,
    generator: TributaryGenerator,
    sender: GeneratorProducer,
    generator_lock: threading.Lock,
) -> FastAPI:
    app = FastAPI(title="Tributary generator control", docs_url=None, redoc_url=None)

    def status() -> dict[str, Any]:
        rate, pattern = control.snapshot()
        with generator_lock:
            drift = asdict(generator.paysim.drift)
            counts = dict(generator.counts)
        return {
            "rate": rate,
            "pattern": pattern,
            "paused": rate == 0,
            "sent": sender.sent,
            "fraud_sent": sender.fraud_sent,
            "labels_sent": sender.labels_sent,
            "labels_pending": sender.labels_pending,
            "events_by_source": counts,
            "drift": drift,
        }

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/status")
    def get_status() -> dict[str, Any]:
        return status()

    @app.post("/control")
    def post_control(body: ControlRequest) -> dict[str, Any]:
        control.update(rate=body.rate, pattern=body.pattern)
        return status()

    @app.post("/drift")
    def post_drift(body: DriftRequest) -> dict[str, Any]:
        with generator_lock:
            event = generator.paysim.inject_drift(
                body.drift_type,
                amount_multiplier=body.amount_multiplier,
                new_category_rate=body.new_category_rate,
                emit_unseen_literal=body.emit_unseen_literal,
            )
        return {"injection": asdict(event), "status": status()}

    @app.post("/drift/reset")
    def post_drift_reset() -> dict[str, Any]:
        with generator_lock:
            event = generator.paysim.reset_drift()
        return {"injection": asdict(event), "status": status()}

    return app
