"""Request/response models. Field names, types and limits copy Sentinel's API exactly
(docs/SENTINEL_INTEGRATION.md section 1), so the scorer works against either back end."""

from __future__ import annotations

from typing import Any, Literal
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field

TransactionType = Literal["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"]
TRANSACTION_FIELDS = (
    "step",
    "type",
    "amount",
    "nameOrig",
    "oldbalanceOrg",
    "nameDest",
    "oldbalanceDest",
)


class TransactionInput(BaseModel):
    """Exactly seven fields; anything else is rejected with 422 (`extra="forbid"`).

    `step` is only checked for >= 1, like Sentinel; the 1..743 range is Tributary's validator rule.
    """

    model_config = ConfigDict(extra="forbid")

    step: int = Field(..., ge=1)
    type: TransactionType
    amount: float = Field(..., ge=0.0)
    # camelCase names are part of the contract (PaySim column names).
    nameOrig: str = Field(..., min_length=1, max_length=64)
    oldbalanceOrg: float = Field(..., ge=0.0)
    nameDest: str = Field(..., min_length=1, max_length=64)
    oldbalanceDest: float = Field(..., ge=0.0)


class BatchTransactionInput(BaseModel):
    """1..max_batch_size items. The upper bound is checked in the endpoint so that it returns 400
    (as the contract says), not 422."""

    model_config = ConfigDict(extra="forbid")

    transactions: list[TransactionInput] = Field(..., min_length=1)


class PredictionResponse(BaseModel):
    request_id: str = Field(default_factory=lambda: str(uuid4()))
    fraud_probability: float = Field(..., ge=0.0, le=1.0)
    decision: Literal["FRAUD", "LEGITIMATE"]
    threshold: float
    model_name: str
    model_version: str
    model_run_id: str
    latency_ms: float
    reason_codes: list[str] | None = None
    shadow_evaluation: dict[str, Any] | None = None


class BatchPredictionResponse(BaseModel):
    predictions: list[PredictionResponse]
    count: int
    total_latency_ms: float


class ModelMetadataResponse(BaseModel):
    model_name: str
    model_version: str
    model_run_id: str
    threshold: float
    backend: Literal["tributary"] = "tributary"
    features: list[str]
    trained_rows: int
    test_pr_auc: float


class InvalidParam(BaseModel):
    name: str
    reason: str


class ProblemDetails(BaseModel):
    """RFC 7807 problem details, as Sentinel returns them."""

    type: str = "about:blank"
    title: str
    status: int
    detail: str
    instance: str | None = None
    invalid_params: list[InvalidParam] | None = None
