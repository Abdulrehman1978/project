# Copied from docs/reference/sentinel_paysim_generator.py, itself a copy of Sentinel's
# services/traffic-simulator/traffic_simulator/generator.py @ 26cb7ee (MIT licence, same author).
# Tributary owns this file from Phase C1. The code below the header is unchanged; Tributary's
# additions (account pool, event time, scenarios) live in accounts.py, clock.py and scenarios.py.
# tests/unit/test_paysim.py checks that the same seed gives the same payloads as the reference.

"""Deterministic, seeded PaySim transaction generator with drift injection controls."""

from __future__ import annotations

import math
import random
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal

PatternType = Literal["steady", "spike", "diurnal"]
DriftType = Literal["covariate_shift", "new_category_rate", "concept_drift"]


@dataclass
class InjectionEvent:
    """Recorded drift injection event with exact UTC timestamp."""

    timestamp: str
    drift_type: DriftType
    params: dict[str, Any]
    active: bool = True


@dataclass
class GeneratedTransaction:
    """Generated transaction payload paired with ground-truth label."""

    payload: dict[str, Any]
    true_label: int


@dataclass
class DriftState:
    """Mutable drift configuration controlled via API or CLI."""

    covariate_shift: bool = False
    amount_multiplier: float = 1.0
    new_category_rate: float = 0.0
    unseen_category: str = "CRYPTO_WIRE"
    emit_unseen_literal: bool = False
    concept_drift: bool = False
    injections: list[InjectionEvent] = field(default_factory=list)


class TransactionGenerator:
    """Deterministic seeded generator for realistic PaySim transaction streams."""

    BASE_TYPES = ["PAYMENT", "CASH_OUT", "CASH_IN", "TRANSFER", "DEBIT"]
    BASE_WEIGHTS = [0.34, 0.35, 0.22, 0.08, 0.01]

    def __init__(self, seed: int = 42) -> None:
        self.seed = seed
        self._rng = random.Random(seed)
        self.drift = DriftState()
        self._step_counter = 650
        self._tx_counter = 0

    def reset_seed(self, seed: int | None = None) -> None:
        """Reset PRNG state for reproducible runs."""
        if seed is not None:
            self.seed = seed
        self._rng = random.Random(self.seed)
        self._step_counter = 650
        self._tx_counter = 0

    def inject_drift(
        self,
        drift_type: DriftType,
        amount_multiplier: float = 12.0,
        new_category_rate: float = 0.25,
        emit_unseen_literal: bool = False,
    ) -> InjectionEvent:
        """Enable a drift mode and record the exact injection timestamp."""
        if drift_type == "covariate_shift":
            self.drift.covariate_shift = True
            self.drift.amount_multiplier = amount_multiplier
            params: dict[str, Any] = {"amount_multiplier": amount_multiplier}
        elif drift_type == "new_category_rate":
            self.drift.new_category_rate = max(0.0, min(1.0, new_category_rate))
            self.drift.emit_unseen_literal = emit_unseen_literal
            params = {
                "new_category_rate": self.drift.new_category_rate,
                "emit_unseen_literal": emit_unseen_literal,
            }
        elif drift_type == "concept_drift":
            self.drift.concept_drift = True
            params = {"concept_drift": True}
        else:
            raise ValueError(f"Unsupported drift_type: {drift_type}")

        event = InjectionEvent(
            timestamp=datetime.now(UTC).isoformat(),
            drift_type=drift_type,
            params=params,
            active=True,
        )
        self.drift.injections.append(event)
        return event

    def reset_drift(self) -> InjectionEvent:
        """Clear all active drift modes and log reset timestamp."""
        self.drift.covariate_shift = False
        self.drift.amount_multiplier = 1.0
        self.drift.new_category_rate = 0.0
        self.drift.emit_unseen_literal = False
        self.drift.concept_drift = False
        event = InjectionEvent(
            timestamp=datetime.now(UTC).isoformat(),
            drift_type="covariate_shift",
            params={"reset": True},
            active=False,
        )
        self.drift.injections.append(event)
        return event

    def effective_rps(self, base_rps: float, pattern: PatternType, tick: int) -> float:
        """Compute instantaneous RPS for steady, spike, or diurnal traffic patterns."""
        if pattern == "steady":
            return base_rps
        if pattern == "spike":
            return base_rps * 3.0 if (tick % 30) < 5 else base_rps
        if pattern == "diurnal":
            factor = 0.5 + 0.5 * (1.0 + math.sin(2.0 * math.pi * (tick % 60) / 60.0))
            return max(0.5, base_rps * factor)
        return base_rps

    def next_transaction(self) -> GeneratedTransaction:
        """Generate one deterministic transaction and its ground-truth fraud label."""
        self._tx_counter += 1
        step = self._step_counter + (self._tx_counter // 50)

        # Choose transaction type
        if self.drift.new_category_rate > 0.0 and self._rng.random() < self.drift.new_category_rate:
            tx_type = self.drift.unseen_category if self.drift.emit_unseen_literal else "DEBIT"
        else:
            tx_type = self._rng.choices(self.BASE_TYPES, weights=self.BASE_WEIGHTS, k=1)[0]

        # Fraud base rate (~1.2% normally, higher under concept drift on PAYMENT)
        is_fraud = 0
        if self.drift.concept_drift:
            # Concept drift: small PAYMENTs become fraudulent; large TRANSFERs become benign
            if tx_type == "PAYMENT" and self._rng.random() < 0.35:
                is_fraud = 1
                amount = round(self._rng.uniform(50.0, 900.0), 2)
                oldbalance_org = round(amount + self._rng.uniform(10.0, 500.0), 2)
                oldbalance_dest = round(self._rng.uniform(0.0, 2000.0), 2)
            else:
                amount = round(self._rng.uniform(500.0, 25000.0), 2)
                oldbalance_org = round(amount * self._rng.uniform(1.2, 4.0), 2)
                oldbalance_dest = round(self._rng.uniform(1000.0, 50000.0), 2)
        else:
            if tx_type in ("TRANSFER", "CASH_OUT") and self._rng.random() < 0.08:
                is_fraud = 1
                amount = round(self._rng.uniform(50000.0, 450000.0), 2)
                oldbalance_org = amount  # classic PaySim account drain
                oldbalance_dest = 0.0
            else:
                amount = round(self._rng.lognormvariate(8.0, 1.1), 2)
                oldbalance_org = round(amount * self._rng.uniform(0.5, 5.0), 2)
                oldbalance_dest = round(self._rng.uniform(0.0, 80000.0), 2)

        if self.drift.covariate_shift:
            amount = round(amount * self.drift.amount_multiplier, 2)
            oldbalance_org = round(oldbalance_org * self.drift.amount_multiplier, 2)

        payload = {
            "step": min(743, max(1, step)),
            "type": tx_type,
            "amount": amount,
            "nameOrig": f"C{1000000 + self._rng.randint(1, 999999)}",
            "oldbalanceOrg": oldbalance_org,
            "nameDest": f"M{2000000 + self._rng.randint(1, 999999)}",
            "oldbalanceDest": oldbalance_dest,
        }
        return GeneratedTransaction(payload=payload, true_label=is_fraud)
