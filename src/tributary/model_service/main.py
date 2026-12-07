"""Process entry point: `tributary model-service`."""

from __future__ import annotations

import logging

import uvicorn

from tributary.model_service.app import ModelServiceSettings, create_app
from tributary.model_service.model import load_bundle

log = logging.getLogger(__name__)


def serve() -> None:
    settings = ModelServiceSettings()
    bundle = load_bundle(settings.model_dir)
    log.info(
        "model loaded",
        extra={"model_version": bundle.version, "threshold": bundle.threshold},
    )
    app = create_app(settings, bundle)
    uvicorn.run(app, host=settings.host, port=settings.port, log_config=None, access_log=False)
