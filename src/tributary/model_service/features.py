"""Model input features, computed from the seven PaySim fields only (stateless).

The same function is used for training and serving, so they cannot drift apart. The features copy
Sentinel's stateless set: amount, log amount, balances, ratios, zero-balance flags, hour of day and
one-hot type (docs/SENTINEL_INTEGRATION.md section 6). Tributary's stateful features (C3) are not
model inputs; they drive the rules fallback.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from typing import Any

import numpy as np
import numpy.typing as npt

TYPES = ("CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER")

FEATURE_NAMES: tuple[str, ...] = (
    "amount",
    "log_amount",
    "oldbalance_org",
    "oldbalance_dest",
    "amount_to_orig_balance",
    "amount_to_dest_balance",
    "orig_balance_zero",
    "dest_balance_zero",
    "drains_orig",
    "hour_of_day",
    *(f"type_{t}" for t in TYPES),
)


def feature_row(tx: Mapping[str, Any]) -> list[float]:
    amount = float(tx["amount"])
    old_orig = float(tx["oldbalanceOrg"])
    old_dest = float(tx["oldbalanceDest"])
    tx_type = str(tx["type"])
    return [
        amount,
        math.log1p(amount),
        old_orig,
        old_dest,
        amount / (old_orig + 1.0),
        amount / (old_dest + 1.0),
        1.0 if old_orig == 0.0 else 0.0,
        1.0 if old_dest == 0.0 else 0.0,
        1.0 if old_orig > 0.0 and amount >= old_orig else 0.0,
        float(int(tx["step"]) % 24),
        *(1.0 if tx_type == t else 0.0 for t in TYPES),
    ]


def feature_matrix(transactions: Sequence[Mapping[str, Any]]) -> npt.NDArray[np.float64]:
    if not transactions:
        return np.empty((0, len(FEATURE_NAMES)), dtype=np.float64)
    return np.asarray([feature_row(tx) for tx in transactions], dtype=np.float64)
