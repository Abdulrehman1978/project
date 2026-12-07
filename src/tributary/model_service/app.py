"""FastAPI app with Sentinel's inference API contract (docs/SENTINEL_INTEGRATION.md sections 1-2).

Endpoints: POST /v1/predict, POST /v1/predict:batch, GET /v1/model, GET /readyz, GET /healthz,
GET /metrics. Errors are RFC 7807 problem details with the contract's status codes:
400 batch too large, 413 body too large, 422 invalid input (one bad item rejects the whole batch),
429 rate limit, 500 inference error, 503 model not loaded, 504 request took too long.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable

from fastapi import FastAPI, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Histogram,
    generate_latest,
)
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict
from starlette.exceptions import HTTPException as StarletteHTTPException

from tributary.model_service.model import ModelBundle
from tributary.model_service.ratelimit import FixedWindowLimiter, parse_limit
from tributary.model_service.schemas import (
    TRANSACTION_FIELDS,
    BatchPredictionResponse,
    BatchTransactionInput,
    InvalidParam,
    ModelMetadataResponse,
    PredictionResponse,
    ProblemDetails,
    TransactionInput,
)

log = logging.getLogger(__name__)
ERROR_BASE = "https://tributary.local/errors/"
PREDICT_ROUTES = frozenset({"/v1/predict", "/v1/predict:batch"})


class ModelServiceSettings(BaseSettings):
    """Defaults equal Sentinel's (docs/SENTINEL_INTEGRATION.md section 2)."""

    model_config = SettingsConfigDict(env_prefix="TRIBUTARY_MODEL_SERVICE_", extra="ignore")

    model_dir: str = Field(default="models", min_length=1)
    rate_limit: str = Field(default="200/minute")
    max_request_size_bytes: int = Field(default=65_536, ge=1)
    request_timeout_seconds: float = Field(default=5.0, gt=0)
    max_batch_size: int = Field(default=500, ge=1)
    host: str = Field(default="0.0.0.0")  # noqa: S104 - container listens on all interfaces
    port: int = Field(default=8000, ge=1, le=65535)


class ProblemError(Exception):
    def __init__(self, status: int, title: str, detail: str, slug: str) -> None:
        super().__init__(detail)
        self.status = status
        self.title = title
        self.detail = detail
        self.slug = slug


def problem_response(
    status: int,
    title: str,
    detail: str,
    slug: str,
    instance: str | None,
    invalid_params: list[InvalidParam] | None = None,
) -> JSONResponse:
    body = ProblemDetails(
        type=ERROR_BASE + slug,
        title=title,
        status=status,
        detail=detail,
        instance=instance,
        invalid_params=invalid_params,
    )
    return JSONResponse(status_code=status, content=body.model_dump())


def create_app(settings: ModelServiceSettings, bundle: ModelBundle | None) -> FastAPI:
    parse_limit(settings.rate_limit)  # fail fast on a bad limit string
    limiter = FixedWindowLimiter(settings.rate_limit)
    registry = CollectorRegistry()
    requests_total = Counter(
        "tributary_model_requests_total",
        "Model API requests",
        ["endpoint", "status"],
        registry=registry,
    )
    inference_seconds = Histogram(
        "tributary_model_inference_seconds",
        "Time spent in model inference per request",
        registry=registry,
    )
    batch_size = Histogram(
        "tributary_model_batch_size",
        "Items per batch request",
        buckets=(1, 10, 50, 100, 200, 300, 500),
        registry=registry,
    )

    app = FastAPI(title="Tributary model service", docs_url=None, redoc_url=None)
    app.state.bundle = bundle

    # -- errors ----------------------------------------------------------------------------------

    @app.exception_handler(ProblemError)
    async def _problem(request: Request, exc: ProblemError) -> JSONResponse:
        return problem_response(exc.status, exc.title, exc.detail, exc.slug, request.url.path)

    @app.exception_handler(RequestValidationError)
    async def _invalid(request: Request, exc: RequestValidationError) -> JSONResponse:
        params = [
            InvalidParam(name=".".join(str(p) for p in err["loc"]), reason=str(err["msg"]))
            for err in exc.errors()
        ]
        return problem_response(
            422,
            "Request Validation Error",
            "The supplied transaction payload failed validation constraints.",
            "invalid-request",
            request.url.path,
            params,
        )

    @app.exception_handler(StarletteHTTPException)
    async def _http(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        return problem_response(
            exc.status_code, "HTTP Error", str(exc.detail), "http", request.url.path
        )

    @app.exception_handler(Exception)
    async def _unexpected(request: Request, exc: Exception) -> JSONResponse:
        log.exception("inference error")
        return problem_response(
            500, "Inference Error", "Model inference failed.", "inference-error", request.url.path
        )

    # -- size limit + timeout for prediction routes -----------------------------------------------

    @app.middleware("http")
    async def _guard(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        path = request.url.path
        if not path.startswith("/v1/predict"):
            return await call_next(request)
        # Metric label: only the two real routes, so arbitrary paths can't create new series.
        endpoint = path if path in PREDICT_ROUTES else "other"
        limit = settings.max_request_size_bytes
        declared = request.headers.get("content-length")
        too_large = declared is not None and declared.isdigit() and int(declared) > limit
        if not too_large:
            too_large = len(await request.body()) > limit
        if too_large:
            requests_total.labels(endpoint, "413").inc()
            return problem_response(
                413,
                "Payload Too Large",
                f"Request size exceeds limit of {limit} bytes",
                "payload-too-large",
                path,
            )
        try:
            response = await asyncio.wait_for(
                call_next(request), timeout=settings.request_timeout_seconds
            )
        except TimeoutError:
            requests_total.labels(endpoint, "504").inc()
            return problem_response(
                504,
                "Gateway Timeout",
                f"Request exceeded {settings.request_timeout_seconds} s",
                "timeout",
                path,
            )
        requests_total.labels(endpoint, str(response.status_code)).inc()
        return response

    # -- helpers ----------------------------------------------------------------------------------

    def require_bundle() -> ModelBundle:
        current: ModelBundle | None = app.state.bundle
        if current is None:
            raise ProblemError(
                503, "Service Unavailable", "Inference model is not ready", "not-ready"
            )
        return current

    def check_rate(request: Request) -> None:
        client = request.client.host if request.client else "unknown"
        if not limiter.allow(client):
            raise ProblemError(
                429,
                "Too Many Requests",
                f"Rate limit exceeded: {settings.rate_limit}",
                "rate-limited",
            )

    def score(items: list[TransactionInput]) -> tuple[list[PredictionResponse], float]:
        current = require_bundle()
        started = time.perf_counter()
        rows = [{f: getattr(item, f) for f in TRANSACTION_FIELDS} for item in items]
        probabilities = current.predict_proba(rows)
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        inference_seconds.observe(elapsed_ms / 1000.0)
        per_item_ms = elapsed_ms / max(1, len(items))
        threshold = current.threshold
        predictions = [
            PredictionResponse(
                fraud_probability=p,
                decision="FRAUD" if p >= threshold else "LEGITIMATE",
                threshold=threshold,
                model_name=current.name,
                model_version=current.version,
                model_run_id=current.run_id,
                latency_ms=round(per_item_ms, 3),
            )
            for p in probabilities
        ]
        return predictions, elapsed_ms

    # -- routes -----------------------------------------------------------------------------------

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    def readyz() -> dict[str, str]:
        require_bundle()
        return {"status": "ready"}

    @app.get("/metrics")
    def metrics() -> Response:
        return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)

    @app.get("/v1/model", response_model=ModelMetadataResponse)
    def model_metadata() -> ModelMetadataResponse:
        current = require_bundle()
        return ModelMetadataResponse(
            model_name=current.name,
            model_version=current.version,
            model_run_id=current.run_id,
            threshold=current.threshold,
            features=list(current.card["features"]),
            trained_rows=int(current.card["rows"]),
            test_pr_auc=float(current.card["test_pr_auc"]),
        )

    @app.post("/v1/predict", response_model=PredictionResponse)
    def predict(request: Request, tx: TransactionInput) -> PredictionResponse:
        check_rate(request)
        predictions, _ = score([tx])
        batch_size.observe(1)
        return predictions[0]

    @app.post("/v1/predict:batch", response_model=BatchPredictionResponse)
    def predict_batch(request: Request, body: BatchTransactionInput) -> BatchPredictionResponse:
        check_rate(request)
        count = len(body.transactions)
        if count > settings.max_batch_size:
            raise ProblemError(
                400,
                "Batch Too Large",
                f"Batch of {count} exceeds max_batch_size {settings.max_batch_size}",
                "batch-too-large",
            )
        predictions, elapsed_ms = score(body.transactions)
        batch_size.observe(count)
        return BatchPredictionResponse(
            predictions=predictions, count=count, total_latency_ms=round(elapsed_ms, 3)
        )

    return app
