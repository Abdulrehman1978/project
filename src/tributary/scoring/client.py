"""Async HTTP client for the model API (`TRIBUTARY_MODEL_URL`): Tributary's model service by
default, or Sentinel's API (phase C8a). Same code for both; only the URL and limits change."""

from __future__ import annotations

import json
from collections.abc import Sequence
from typing import Any

import httpx

from tributary.model_service.schemas import TRANSACTION_FIELDS


class ModelApiError(Exception):
    """The model API answered with a non-200 status or an unusable body."""

    def __init__(self, status: int | None, detail: str) -> None:
        super().__init__(f"model API error {status}: {detail}")
        self.status = status
        self.detail = detail


class RequestTooLargeError(ValueError):
    """The batch body would exceed the API's size limit. C1 fails loudly; C3 splits the batch."""


def contract_payload(transaction: dict[str, Any]) -> dict[str, Any]:
    """Exactly the seven fields the API accepts; extra fields would cause a 422."""
    return {field: transaction[field] for field in TRANSACTION_FIELDS}


def batch_body(items: Sequence[dict[str, Any]]) -> bytes:
    return json.dumps({"transactions": list(items)}, separators=(",", ":")).encode("utf-8")


class ModelClient:
    def __init__(
        self,
        base_url: str,
        timeout_seconds: float,
        max_request_bytes: int,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.max_request_bytes = max_request_bytes
        self._client = httpx.AsyncClient(
            base_url=base_url, timeout=timeout_seconds, transport=transport
        )

    async def predict_batch(self, items: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
        """Score a batch; predictions come back in request order (checked by count)."""
        if not items:
            return []
        body = batch_body(items)
        if len(body) > self.max_request_bytes:
            raise RequestTooLargeError(
                f"batch of {len(items)} is {len(body)} bytes, over {self.max_request_bytes}"
            )
        try:
            response = await self._client.post(
                "/v1/predict:batch", content=body, headers={"content-type": "application/json"}
            )
        except httpx.HTTPError as exc:
            raise ModelApiError(None, f"{type(exc).__name__}: {exc}") from exc
        if response.status_code != 200:
            raise ModelApiError(response.status_code, response.text[:500])
        data = response.json()
        predictions = data.get("predictions")
        if not isinstance(predictions, list) or data.get("count") != len(items):
            raise ModelApiError(200, f"expected {len(items)} predictions, got {data.get('count')}")
        if len(predictions) != len(items):
            raise ModelApiError(200, f"count={data.get('count')} but {len(predictions)} items")
        return predictions

    async def model_info(self) -> dict[str, Any]:
        response = await self._client.get("/v1/model")
        if response.status_code != 200:
            raise ModelApiError(response.status_code, response.text[:500])
        info: dict[str, Any] = response.json()
        return info

    async def aclose(self) -> None:
        await self._client.aclose()
