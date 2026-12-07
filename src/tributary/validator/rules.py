"""Business rules for an incoming transaction (AGENTS.md section 8.2).

They mirror the model API's request schema (allowed types, amounts and balances >= 0, ID lengths
1..64) and add Tributary's own rules: `step` 1..743, a UUID v4 `transaction_id`, finite numbers,
schema_version 1, and `event_time` no more than 5 minutes in the future.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

MAX_FUTURE = timedelta(minutes=5)


class ValidTransaction(BaseModel):
    model_config = ConfigDict(extra="forbid")

    transaction_id: str
    event_time: datetime
    produced_at: datetime
    step: int = Field(ge=1, le=743)
    type: Literal["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"]
    amount: float = Field(ge=0.0, allow_inf_nan=False)
    nameOrig: str = Field(min_length=1, max_length=64)
    oldbalanceOrg: float = Field(ge=0.0, allow_inf_nan=False)
    nameDest: str = Field(min_length=1, max_length=64)
    oldbalanceDest: float = Field(ge=0.0, allow_inf_nan=False)
    schema_version: Literal[1]

    @field_validator("transaction_id")
    @classmethod
    def _uuid4(cls, value: str) -> str:
        parsed = uuid.UUID(value)
        if parsed.version != 4 or str(parsed) != value.lower():
            raise ValueError("must be a canonical UUID v4")
        return value

    @field_validator("event_time", "produced_at")
    @classmethod
    def _aware(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("must be timezone-aware")
        return value


@dataclass(frozen=True)
class Verdict:
    valid: bool
    reason: str | None = None  # machine-readable, e.g. "step:less_than_equal"


def validate(record: dict[str, Any], now: datetime) -> Verdict:
    """Check one decoded record. The reason names the first failing field and rule."""
    try:
        tx = ValidTransaction.model_validate(record)
    except ValidationError as exc:
        first = exc.errors()[0]
        field = ".".join(str(p) for p in first["loc"]) or "record"
        return Verdict(False, f"{field}:{first['type']}")
    if tx.event_time > now + MAX_FUTURE:
        return Verdict(False, "event_time:in_future")
    return Verdict(True)
