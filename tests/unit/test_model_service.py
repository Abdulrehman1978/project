"""Model features, rate limiter, training determinism, model loading and the scoring client."""

from __future__ import annotations

import asyncio
import json
import math
import shutil
from pathlib import Path
from typing import Any

import httpx
import numpy as np
import pytest
from fakes import make_transaction

from tributary.model_service.features import FEATURE_NAMES, feature_matrix, feature_row
from tributary.model_service.model import CARD_FILE, load_bundle
from tributary.model_service.ratelimit import FixedWindowLimiter, parse_limit
from tributary.model_service.train import (
    best_f1_threshold,
    data_hash,
    generate_dataset,
    recall_by_source,
    train,
)
from tributary.scoring.client import (
    ModelApiError,
    ModelClient,
    RequestTooLargeError,
    batch_body,
    contract_payload,
)

# -- features -------------------------------------------------------------------------------------


def test_feature_row() -> None:
    tx = make_transaction(type="TRANSFER", amount=181.0, oldbalanceOrg=181.0, step=27)
    row = dict(zip(FEATURE_NAMES, feature_row(tx), strict=True))
    assert row["log_amount"] == pytest.approx(math.log1p(181.0))
    assert row["amount_to_orig_balance"] == pytest.approx(181.0 / 182.0)
    assert row["dest_balance_zero"] == 1.0 and row["orig_balance_zero"] == 0.0
    assert row["drains_orig"] == 1.0
    assert row["hour_of_day"] == 3.0
    assert row["type_TRANSFER"] == 1.0 and row["type_PAYMENT"] == 0.0


def test_feature_matrix_shape() -> None:
    assert feature_matrix([]).shape == (0, len(FEATURE_NAMES))
    assert feature_matrix([make_transaction(), make_transaction()]).shape == (2, len(FEATURE_NAMES))


# -- rate limiter ---------------------------------------------------------------------------------


def test_parse_limit() -> None:
    assert parse_limit("200/minute") == (200, 60)
    assert parse_limit(" 5 / second ") == (5, 1)
    for bad in ("200", "x/minute", "0/minute", "10/fortnight"):
        with pytest.raises(ValueError):
            parse_limit(bad)


def test_fixed_window_limiter() -> None:
    now = [0.0]
    limiter = FixedWindowLimiter("2/minute", clock=lambda: now[0])
    assert limiter.allow("a") and limiter.allow("a")
    assert not limiter.allow("a")
    assert limiter.allow("b")  # separate client
    now[0] = 60.0
    assert limiter.allow("a")  # new window


# -- training -------------------------------------------------------------------------------------


def test_dataset_is_deterministic() -> None:
    x1, y1, s1 = generate_dataset(1_500, seed=3)
    x2, y2, s2 = generate_dataset(1_500, seed=3)
    assert data_hash(x1, y1) == data_hash(x2, y2) and s1 == s2
    x3, y3, _ = generate_dataset(1_500, seed=4)
    assert data_hash(x3, y3) != data_hash(x1, y1)


def test_recall_by_source() -> None:
    sources = ["base", "card_testing", "card_testing", "paysim_drain", "base"]
    y = np.asarray([0, 1, 1, 1, 0], dtype=np.int64)
    predicted = np.asarray([False, True, False, True, True])
    assert recall_by_source(sources, y, predicted) == {
        "card_testing": {"fraud_rows": 2, "caught": 1, "recall": 0.5},
        "paysim_drain": {"fraud_rows": 1, "caught": 1, "recall": 1.0},
    }


def test_best_f1_threshold() -> None:
    y = np.asarray([0, 0, 1, 1], dtype=np.int64)
    scores = np.asarray([0.1, 0.2, 0.8, 0.9])
    assert best_f1_threshold(y, scores) == pytest.approx(0.8)


def test_training_is_deterministic(tmp_path: Path, trained_model_dir: Path) -> None:
    card = train(rows=2_000, seed=7, out_dir=tmp_path)
    original = json.loads((trained_model_dir / CARD_FILE).read_text())
    assert card == original
    first, second = load_bundle(trained_model_dir), load_bundle(tmp_path)
    sample = [make_transaction(amount=a) for a in (10.0, 181.0, 50_000.0)]
    assert first.predict_proba(sample) == second.predict_proba(sample)


def test_model_card_contents(trained_model_dir: Path) -> None:
    card = json.loads((trained_model_dir / CARD_FILE).read_text())
    assert card["rows"] == 2_000 and card["seed"] == 7
    assert card["split"] == {"train": 1_400, "validation": 300, "test": 300}
    assert card["features"] == list(FEATURE_NAMES)
    assert 0 < card["fraud_rate"] < 1 and 0 <= card["threshold"] <= 1
    assert card["model_version"] == "hgb-" + card["data_sha256"][:12]


def test_train_needs_enough_rows(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        train(rows=10, out_dir=tmp_path)


def test_bundle_rejects_mismatched_features(tmp_path: Path, trained_model_dir: Path) -> None:
    shutil.copytree(trained_model_dir, tmp_path / "m")
    card_path = tmp_path / "m" / CARD_FILE
    card = json.loads(card_path.read_text())
    card["features"] = card["features"][:-1]
    card_path.write_text(json.dumps(card))
    with pytest.raises(ValueError, match="features"):
        load_bundle(tmp_path / "m")


def test_bundle_scores(trained_model_dir: Path) -> None:
    bundle = load_bundle(trained_model_dir)
    assert bundle.predict_proba([]) == []
    probabilities = bundle.predict_proba([make_transaction(), make_transaction(amount=5.0)])
    assert len(probabilities) == 2 and all(0.0 <= p <= 1.0 for p in probabilities)
    assert bundle.name == "tributary-fraud-model" and bundle.version.startswith("hgb-")
    assert len(bundle.run_id) == 32 and 0 <= bundle.threshold <= 1


# -- client ---------------------------------------------------------------------------------------


def _client(handler: httpx.MockTransport, max_bytes: int = 65_536) -> ModelClient:
    return ModelClient("http://model", 6.0, max_bytes, transport=handler)


def test_contract_payload_keeps_only_seven_fields() -> None:
    payload = contract_payload(make_transaction())
    assert list(payload) == [
        "step",
        "type",
        "amount",
        "nameOrig",
        "oldbalanceOrg",
        "nameDest",
        "oldbalanceDest",
    ]


def test_client_errors() -> None:
    def wrong_count(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"predictions": [], "count": 0})

    def server_error(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="boom")

    def broken(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused")

    def inconsistent(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"predictions": [], "count": 1})

    items = [contract_payload(make_transaction())]

    async def run(client: ModelClient) -> None:
        try:
            await client.predict_batch(items)
        finally:
            await client.aclose()

    for handler, status in (
        (wrong_count, 200),
        (server_error, 500),
        (broken, None),
        (inconsistent, 200),
    ):
        with pytest.raises(ModelApiError) as info:
            asyncio.run(run(_client(httpx.MockTransport(handler))))
        assert info.value.status == status

    with pytest.raises(RequestTooLargeError):
        asyncio.run(run(_client(httpx.MockTransport(server_error), max_bytes=50)))


def test_client_empty_batch_and_model_info() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/model":
            return httpx.Response(200, json={"model_version": "v"})
        return httpx.Response(404)

    async def run() -> tuple[list[dict[str, Any]], dict[str, Any]]:
        client = _client(httpx.MockTransport(handler))
        try:
            return await client.predict_batch([]), await client.model_info()
        finally:
            await client.aclose()

    empty, info = asyncio.run(run())
    assert empty == [] and info == {"model_version": "v"}

    async def missing() -> None:
        client = _client(httpx.MockTransport(lambda r: httpx.Response(503)))
        try:
            await client.model_info()
        finally:
            await client.aclose()

    with pytest.raises(ModelApiError):
        asyncio.run(missing())


def test_largest_default_batch_fits_in_64_kb() -> None:
    """AGENTS.md 8.4: the batch size must keep the body under 64 KB. Worst case: 100 items
    with the longest IDs (64 chars) and the largest realistic numbers."""
    widest = make_transaction(
        type="CASH_OUT",
        nameOrig="C" * 64,
        nameDest="M" * 64,
        amount=99_999_999.99,
        oldbalanceOrg=99_999_999.99,
        oldbalanceDest=99_999_999.99,
        step=743,
    )
    body = batch_body([contract_payload(widest)] * 100)
    assert len(body) < 65_536
    # ...and the API's max batch (500) of such items would NOT fit, which is why C3 must split.
    assert len(batch_body([contract_payload(widest)] * 500)) > 65_536
