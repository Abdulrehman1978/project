"""Fraud scenarios that stateful features can catch (AGENTS.md section 8.1).

Each scenario returns a list of planned transactions with offsets from "now" in simulated time.
The generator schedules them and emits each when the clock reaches it, using the account's
balance at that moment. Every scenario transaction is labelled fraud.

- Account takeover drain: TRANSFER of (almost) the whole balance to a mule, then 1-2 hours later a
  CASH_OUT of the same amount from the mule.
- Card-testing burst: 8-15 tiny PAYMENTs from one account within a few minutes.
- Velocity spike: an account suddenly makes 10-20 ordinary-looking transactions within ~1 hour,
  about 10x its usual rate.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Literal

from tributary.generator.accounts import AccountPool

ScenarioName = Literal["ato_drain", "card_testing", "velocity_spike"]
TxType = Literal["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"]


@dataclass(frozen=True)
class PlannedTx:
    offset_seconds: float
    type: TxType
    orig: str
    dest: str
    amount: float | None  # None = "everything the account holds at that moment"
    scenario: ScenarioName


@dataclass
class ScenarioMix:
    """Per-base-transaction probability of starting each scenario.

    Defaults put roughly 1% of all events in scenarios (each scenario emits 2, 8-15 or 10-20
    events), on top of PaySim's own drain fraud (8% of TRANSFER/CASH_OUT, about 3.4% of events).
    """

    ato_drain: float = 0.001
    card_testing: float = 0.0005
    velocity_spike: float = 0.0003

    def __post_init__(self) -> None:
        for name in ("ato_drain", "card_testing", "velocity_spike"):
            value = getattr(self, name)
            if not 0.0 <= value <= 1.0:
                raise ValueError(f"{name} must be in [0, 1], got {value}")


@dataclass
class ScenarioPlanner:
    rng: random.Random
    pool: AccountPool
    mix: ScenarioMix = field(default_factory=ScenarioMix)

    def maybe_start(self) -> list[PlannedTx]:
        """Roll the dice once per base transaction; return the planned scenario, if any."""
        roll = self.rng.random()
        if roll < self.mix.ato_drain:
            return self.ato_drain()
        roll -= self.mix.ato_drain
        if roll < self.mix.card_testing:
            return self.card_testing()
        roll -= self.mix.card_testing
        if roll < self.mix.velocity_spike:
            return self.velocity_spike()
        return []

    def ato_drain(self) -> list[PlannedTx]:
        victim = self.pool.pick_with_balance(minimum=100.0)
        mule = self.pool.pick_other(victim.account_id)
        # 1.0-1.9 h later: within "1-2 steps" and inside the 2 h drain_then_cashout window.
        cash_out_after = self.rng.uniform(3600.0, 6840.0)
        return [
            PlannedTx(0.0, "TRANSFER", victim.account_id, mule.account_id, None, "ato_drain"),
            # amount=None again: the mule cashes out what it holds (normally the drained amount).
            PlannedTx(
                cash_out_after, "CASH_OUT", mule.account_id, self.pool.merchant(), None, "ato_drain"
            ),
        ]

    def card_testing(self) -> list[PlannedTx]:
        account = self.pool.pick_with_balance(minimum=200.0)
        count = self.rng.randint(8, 15)
        offset = 0.0
        planned: list[PlannedTx] = []
        for _ in range(count):
            planned.append(
                PlannedTx(
                    offset,
                    "PAYMENT",
                    account.account_id,
                    self.pool.merchant(),
                    round(self.rng.uniform(1.0, 20.0), 2),
                    "card_testing",
                )
            )
            offset += self.rng.uniform(5.0, 60.0)
        return planned

    def velocity_spike(self) -> list[PlannedTx]:
        # 10-20 payments of ~400 each on average: the account needs real money behind it.
        account = self.pool.pick_with_balance(minimum=10_000.0)
        count = self.rng.randint(10, 20)
        offset = 0.0
        planned: list[PlannedTx] = []
        for _ in range(count):
            tx_type: TxType = self.rng.choice(["PAYMENT", "TRANSFER", "CASH_OUT"])
            dest = (
                self.pool.pick_other(account.account_id).account_id
                if tx_type == "TRANSFER"
                else self.pool.merchant()
            )
            planned.append(
                PlannedTx(
                    offset,
                    tx_type,
                    account.account_id,
                    dest,
                    round(self.rng.lognormvariate(6.0, 0.8), 2),
                    "velocity_spike",
                )
            )
            offset += self.rng.uniform(30.0, 300.0)
        return planned
