"""Contract tests for the model API (docs/SENTINEL_INTEGRATION.md sections 1-2).

By default they run in-process against Tributary's FastAPI app. Set TRIBUTARY_CONTRACT_URL to run
the same checks against a live server: CI points them at the model-service container, and phase
C8a can point them at Sentinel. Checks that need special server settings (a tiny rate limit, a
missing model, a slow model) only run in-process and are skipped against a live URL.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any, Protocol

import httpx
import pytest
from fastapi.testclient import TestClient

from tributary.model_service.app import ModelServiceSettings, create_app
from tributary.model_service.model import ModelBundle, load_bundle

LIVE_URL = os.environ.get("TRIBUTARY_CONTRACT_URL")
in_process_only = pytest.mark.skipif(LIVE_URL is not None, reason="needs in-process settings")


class ResponseLike(Protocol):
    @property
    def status_code(self) -> int: ...
    @property
    def text(self) -> str: ...
    def json(self) -> Any: ...


class ApiClient(Protocol):
    """What the tests need from either httpx.Client (live) or FastAPI's TestClient."""

    def get(self, url: str) -> ResponseLike: ...
    def post(self, url: str, *, json: Any) -> ResponseLike: ...


def tx(**overrides: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "step": 1,
        "type": "TRANSFER",
        "amount": 181.0,
        "nameOrig": "C1000042",
        "oldbalanceOrg": 181.0,
        "nameDest": "C1000077",
        "oldbalanceDest": 0.0,
    }
    body.update(overrides)
    return body


def compact(i: int) -> dict[str, Any]:
    """The smallest valid item, so 501 of them stay under the 64 KB body limit."""
    return {
        "step": 1,
        "type": "DEBIT",
        "amount": i,
        "nameOrig": "C",
        "oldbalanceOrg": 0,
        "nameDest": "M",
        "oldbalanceDest": 0,
    }


def _settings(**overrides: Any) -> ModelServiceSettings:
    return ModelServiceSettings(_env_file=None, **overrides)


@pytest.fixture
def api(trained_model_dir: Path) -> Iterator[ApiClient]:
    if LIVE_URL:
        with httpx.Client(base_url=LIVE_URL, timeout=10.0) as client:
            yield client
    else:
        app = create_app(_settings(), load_bundle(trained_model_dir))
        with TestClient(app) as client:
            yield client


def assert_problem(response: ResponseLike, status: int) -> dict[str, Any]:
    assert response.status_code == status, response.text
    body: dict[str, Any] = response.json()
    for field in ("type", "title", "status", "detail"):
        assert field in body, body
    assert body["status"] == status
    return body


# -- happy paths ----------------------------------------------------------------------------------


def test_health_and_readiness(api: ApiClient) -> None:
    assert api.get("/healthz").status_code == 200
    assert api.get("/readyz").status_code == 200


def test_model_metadata(api: ApiClient) -> None:
    body = api.get("/v1/model").json()
    assert body["model_name"] and body["model_version"]
    assert 0.0 <= body["threshold"] <= 1.0


def test_single_prediction_shape(api: ApiClient) -> None:
    body = api.post("/v1/predict", json=tx()).json()
    for field in (
        "request_id",
        "fraud_probability",
        "decision",
        "threshold",
        "model_name",
        "model_version",
        "model_run_id",
        "latency_ms",
    ):
        assert field in body
    assert 0.0 <= body["fraud_probability"] <= 1.0
    expected = "FRAUD" if body["fraud_probability"] >= body["threshold"] else "LEGITIMATE"
    assert body["decision"] == expected


def test_batch_predictions_come_back_in_request_order(api: ApiClient) -> None:
    items = [
        tx(amount=10.0, oldbalanceOrg=5_000.0),
        tx(amount=250_000.0, oldbalanceOrg=250_000.0, type="CASH_OUT"),
        tx(amount=55.5, type="PAYMENT", nameDest="M2000001"),
    ]
    batch = api.post("/v1/predict:batch", json={"transactions": items}).json()
    assert batch["count"] == len(items) == len(batch["predictions"])
    singles = [api.post("/v1/predict", json=item).json()["fraud_probability"] for item in items]
    assert [p["fraud_probability"] for p in batch["predictions"]] == pytest.approx(singles)


# -- errors ---------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad",
    [
        tx(transaction_id="extra field"),
        tx(type="CRYPTO_WIRE"),
        tx(amount=-1.0),
        tx(step=0),
        tx(nameOrig=""),
        tx(nameDest="X" * 65),
    ],
)
def test_invalid_input_is_422(api: ApiClient, bad: dict[str, Any]) -> None:
    assert_problem(api.post("/v1/predict", json=bad), 422)


def test_one_bad_item_rejects_the_whole_batch(api: ApiClient) -> None:
    response = api.post("/v1/predict:batch", json={"transactions": [tx(), tx(amount=-5.0), tx()]})
    assert_problem(response, 422)


def test_missing_field_and_empty_batch_are_422(api: ApiClient) -> None:
    item = tx()
    del item["amount"]
    assert_problem(api.post("/v1/predict", json=item), 422)
    assert_problem(api.post("/v1/predict:batch", json={"transactions": []}), 422)


def test_step_has_no_upper_bound_on_the_server(api: ApiClient) -> None:
    """The 1..743 range is Tributary's validator rule, not part of the API (contract §1.1)."""
    assert api.post("/v1/predict", json=tx(step=744)).status_code == 200


def test_batch_over_max_size_is_400(api: ApiClient) -> None:
    body = {"transactions": [compact(i) for i in range(501)]}
    assert_problem(api.post("/v1/predict:batch", json=body), 400)


def test_body_over_64_kb_is_413(api: ApiClient) -> None:
    big = {"transactions": [tx(nameOrig="C" * 64, nameDest="M" * 64) for _ in range(400)]}
    assert_problem(api.post("/v1/predict:batch", json=big), 413)


# -- in-process only: server settings the test controls -------------------------------------------


@in_process_only
def test_rate_limit_is_429(trained_model_dir: Path) -> None:
    app = create_app(_settings(rate_limit="2/minute"), load_bundle(trained_model_dir))
    with TestClient(app) as client:
        assert client.post("/v1/predict", json=tx()).status_code == 200
        assert client.post("/v1/predict", json=tx()).status_code == 200
        assert_problem(client.post("/v1/predict", json=tx()), 429)
        assert client.get("/healthz").status_code == 200  # probes are not rate limited


@in_process_only
def test_model_not_loaded_is_503() -> None:
    with TestClient(create_app(_settings(), None)) as client:
        assert_problem(client.get("/readyz"), 503)
        assert_problem(client.post("/v1/predict", json=tx()), 503)
        assert_problem(client.get("/v1/model"), 503)
        assert client.get("/healthz").status_code == 200


class _SlowBundle(ModelBundle):
    def predict_proba(self, transactions: Any) -> list[float]:
        import time

        time.sleep(0.5)
        return super().predict_proba(transactions)


class _BrokenBundle(ModelBundle):
    def predict_proba(self, transactions: Any) -> list[float]:
        raise RuntimeError("model exploded")


@in_process_only
def test_slow_inference_is_504(trained_model_dir: Path) -> None:
    real = load_bundle(trained_model_dir)
    app = create_app(
        _settings(request_timeout_seconds=0.05), _SlowBundle(real.estimator, real.card)
    )
    with TestClient(app) as client:
        assert_problem(client.post("/v1/predict", json=tx()), 504)


@in_process_only
def test_inference_error_is_500(trained_model_dir: Path) -> None:
    real = load_bundle(trained_model_dir)
    app = create_app(_settings(), _BrokenBundle(real.estimator, real.card))
    with TestClient(app, raise_server_exceptions=False) as client:
        assert_problem(client.post("/v1/predict", json=tx()), 500)


@in_process_only
def test_unknown_route_is_a_problem_document(api: ApiClient) -> None:
    assert_problem(api.get("/nope"), 404)


@in_process_only
def test_metrics_endpoint(api: ApiClient) -> None:
    api.post("/v1/predict", json=tx())
    text = api.get("/metrics").text
    assert "tributary_model_requests_total" in text
    assert "tributary_model_inference_seconds" in text


@in_process_only
def test_bad_rate_limit_setting_fails_fast(trained_model_dir: Path) -> None:
    with pytest.raises(ValueError):
        create_app(_settings(rate_limit="lots"), load_bundle(trained_model_dir))
