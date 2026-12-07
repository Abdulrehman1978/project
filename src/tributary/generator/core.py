"""Tributary's transaction generator: PaySim logic + account pool + event time + fraud scenarios.

Pure Python, no Kafka: the Kafka producer (`producer.py`) and the model training step
(`model_service/train.py`) both use it.

How one event is made:
1. The simulated clock advances. If a scenario transaction is due, it is emitted.
2. Otherwise `paysim.TransactionGenerator` (Sentinel's logic, unchanged) picks the type, amount
   and fraud label, and the account pool supplies the accounts and their real balances:
   - PaySim "drain" fraud empties a real account's whole balance (to a mule for TRANSFER).
   - A normal debit larger than the balance is reduced to part of the balance; an account with
     almost nothing left makes a CASH_IN instead.
   - Balances persist: debits reduce them, credits (CASH_IN, received TRANSFERs) increase them.
3. With a small probability per event, a fraud scenario is scheduled (`scenarios.py`).
"""

from __future__ import annotations

import heapq
import random
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from tributary.generator.accounts import AccountPool
from tributary.generator.clock import SimClock, utc_now
from tributary.generator.paysim import TransactionGenerator
from tributary.generator.scenarios import PlannedTx, ScenarioMix, ScenarioPlanner

DEBIT_TYPES = frozenset({"PAYMENT", "DEBIT", "CASH_OUT", "TRANSFER"})
SCHEMA_VERSION = 1


@dataclass(frozen=True)
class GeneratedEvent:
    transaction: dict[str, Any]  # Avro Transaction fields except produced_at (set when sent)
    is_fraud: bool
    source: str  # "base", "paysim_drain", or a scenario name


class TributaryGenerator:
    def __init__(
        self,
        seed: int = 42,
        pool_size: int = 5_000,
        start: datetime | None = None,
        mean_gap_seconds: float = 60.0,
        now_fn: Callable[[], datetime] | None = utc_now,
        mix: ScenarioMix | None = None,
        lookback: timedelta = timedelta(days=30),
    ) -> None:
        self.seed = seed
        self.paysim = TransactionGenerator(seed)
        # Separate random streams, so adding a feature to one part does not shift the others.
        self._id_rng = random.Random(seed + 1)
        self._balance_rng = random.Random(seed + 2)
        self.pool = AccountPool(random.Random(seed + 3), size=pool_size)
        self.planner = ScenarioPlanner(random.Random(seed + 4), self.pool, mix or ScenarioMix())
        if start is None:
            base = now_fn() if now_fn is not None else datetime.now(UTC)
            start = (base - lookback).replace(minute=0, second=0, microsecond=0)
        self.clock = SimClock(random.Random(seed + 5), start, mean_gap_seconds, now_fn)
        self._pending: list[tuple[datetime, int, PlannedTx]] = []
        self._seq = 0
        self.counts: dict[str, int] = {}

    # -- public -------------------------------------------------------------------------------

    def next_event(self) -> GeneratedEvent:
        now = self.clock.tick()
        event: GeneratedEvent | None = None
        while event is None and self._pending and self._pending[0][0] <= now:
            due, _, planned = heapq.heappop(self._pending)
            event = self._emit_planned(planned, due)
            if event is None:
                self.counts["scenario_skipped"] = self.counts.get("scenario_skipped", 0) + 1
        if event is None:
            for planned in self.planner.maybe_start():
                self._schedule(planned, now)
            event = self._emit_base(now)
        self.counts[event.source] = self.counts.get(event.source, 0) + 1
        return event

    @property
    def pending_scenario_events(self) -> int:
        return len(self._pending)

    # -- internals ------------------------------------------------------------------------------

    def _schedule(self, planned: PlannedTx, now: datetime) -> None:
        due = now + timedelta(seconds=planned.offset_seconds)
        self._seq += 1
        heapq.heappush(self._pending, (due, self._seq, planned))

    def _new_id(self) -> str:
        return str(uuid.UUID(int=self._id_rng.getrandbits(128), version=4))

    def _record(
        self,
        when: datetime,
        tx_type: str,
        amount: float,
        orig: str,
        old_orig: float,
        dest: str,
        old_dest: float,
    ) -> dict[str, Any]:
        return {
            "transaction_id": self._new_id(),
            "event_time": when,
            "step": self.clock.step_at(when),
            "type": tx_type,
            "amount": round(amount, 2),
            "nameOrig": orig,
            "oldbalanceOrg": round(old_orig, 2),
            "nameDest": dest,
            "oldbalanceDest": round(old_dest, 2),
            "schema_version": SCHEMA_VERSION,
        }

    def _emit_base(self, when: datetime) -> GeneratedEvent:
        generated = self.paysim.next_transaction()
        payload = generated.payload
        tx_type = str(payload["type"])
        amount = float(payload["amount"])

        if generated.true_label == 1 and tx_type in ("TRANSFER", "CASH_OUT"):
            # PaySim drain fraud: empty a real account.
            victim = self.pool.pick_with_balance(minimum=1_000.0)
            old_orig = victim.balance
            if tx_type == "TRANSFER":
                mule = self.pool.pick_other(victim.account_id)
                dest_id, old_dest = mule.account_id, mule.balance
                victim.debit(old_orig)
                mule.credit(old_orig)
            else:
                dest_id, old_dest = self.pool.merchant(), 0.0
                victim.debit(old_orig)
            record = self._record(
                when, tx_type, old_orig, victim.account_id, old_orig, dest_id, old_dest
            )
            return GeneratedEvent(record, True, "paysim_drain")

        orig = self.pool.pick()
        old_orig = orig.balance
        if tx_type in DEBIT_TYPES and amount > orig.balance:
            if orig.balance >= 10.0:
                amount = round(orig.balance * self._balance_rng.uniform(0.1, 0.9), 2)
            else:
                tx_type = "CASH_IN"  # nearly empty account: a deposit instead

        if tx_type == "TRANSFER":
            receiver = self.pool.pick_other(orig.account_id)
            dest_id, old_dest = receiver.account_id, receiver.balance
            orig.debit(amount)
            receiver.credit(amount)
        else:
            dest_id, old_dest = self.pool.merchant(), float(payload["oldbalanceDest"])
            if tx_type == "CASH_IN":
                orig.credit(amount)
            elif tx_type in DEBIT_TYPES:
                orig.debit(amount)
            # Any other type (drift mode `new_category_rate` can emit CRYPTO_WIRE) is passed
            # through without touching balances; the validator rejects it downstream.

        record = self._record(when, tx_type, amount, orig.account_id, old_orig, dest_id, old_dest)
        return GeneratedEvent(record, generated.true_label == 1, "base")

    def _emit_planned(self, planned: PlannedTx, when: datetime) -> GeneratedEvent | None:
        """Emit a scheduled scenario transaction, or None (skipped) when the account can no
        longer pay for it, e.g. it was emptied by another transaction in the meantime."""
        orig = self.pool.get(planned.orig)
        if orig is None:  # pragma: no cover - planner only uses pool accounts as origin
            raise RuntimeError(f"unknown account {planned.orig}")
        wanted = orig.balance if planned.amount is None else planned.amount
        if orig.balance < 1.0 or orig.balance < wanted:
            return None
        amount = wanted
        old_orig = orig.balance
        receiver = self.pool.get(planned.dest)
        old_dest = receiver.balance if receiver is not None else 0.0
        orig.debit(amount)
        if receiver is not None:
            receiver.credit(amount)
        record = self._record(
            when, planned.type, amount, orig.account_id, old_orig, planned.dest, old_dest
        )
        return GeneratedEvent(record, True, planned.scenario)
