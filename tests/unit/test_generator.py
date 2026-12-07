"""Account pool, simulated clock, scenarios and the combined generator."""

from __future__ import annotations

import random
from collections import Counter
from datetime import UTC, datetime, timedelta

import pytest

from tributary.generator.accounts import Account, AccountPool
from tributary.generator.clock import PAYSIM_STEPS, SimClock
from tributary.generator.core import TributaryGenerator
from tributary.generator.scenarios import ScenarioMix, ScenarioPlanner

START = datetime(2026, 1, 1, tzinfo=UTC)


# -- accounts -------------------------------------------------------------------------------------


def test_account_debit_and_credit() -> None:
    account = Account("C1", 100.0)
    account.debit(40.0)
    account.credit(5.5)
    assert account.balance == 65.5
    with pytest.raises(ValueError):
        account.debit(1_000.0)
    with pytest.raises(ValueError):
        account.debit(-1.0)
    with pytest.raises(ValueError):
        account.credit(-1.0)


def test_pool_is_deterministic_and_skewed() -> None:
    first = AccountPool(random.Random(1), size=1_000)
    second = AccountPool(random.Random(1), size=1_000)
    picks_a = [first.pick().account_id for _ in range(5_000)]
    picks_b = [second.pick().account_id for _ in range(5_000)]
    assert picks_a == picks_b
    counts = Counter(picks_a)
    # Rank 1 is much busier than an account in the middle of the pool.
    assert counts["C1000001"] > 10 * counts.get("C1000500", 1)
    assert len(first) == 1_000
    assert first.get("C1000001") is first.accounts[0]
    assert first.get("C9") is None


def test_default_skew_keeps_the_busiest_account_at_a_few_percent() -> None:
    pool = AccountPool(random.Random(9))  # defaults: 5,000 accounts, Zipf s = 0.8
    picks = Counter(pool.pick().account_id for _ in range(20_000))
    top_share = picks.most_common(1)[0][1] / 20_000
    assert 0.02 <= top_share <= 0.06


def test_pool_requires_two_accounts() -> None:
    with pytest.raises(ValueError):
        AccountPool(random.Random(1), size=1)


def test_pick_other_never_returns_excluded() -> None:
    pool = AccountPool(random.Random(2), size=2)
    for _ in range(50):
        assert pool.pick_other("C1000001").account_id == "C1000002"


def test_pick_with_balance_tops_up_when_nobody_qualifies() -> None:
    pool = AccountPool(random.Random(3), size=5)
    for account in pool.accounts:
        account.balance = 0.0
    account = pool.pick_with_balance(minimum=100.0, tries=3)
    assert account.balance >= 150.0


def test_merchant_ids() -> None:
    assert AccountPool(random.Random(4), size=2).merchant().startswith("M2")


# -- clock ----------------------------------------------------------------------------------------


def test_clock_moves_forward_and_respects_now() -> None:
    now = START + timedelta(minutes=10)
    clock = SimClock(random.Random(1), START, mean_gap_seconds=60.0, now_fn=lambda: now)
    times = [clock.tick() for _ in range(200)]
    assert times == sorted(times)
    assert max(times) <= now
    assert times[-1] == now  # 200 events x ~60 s would pass `now`; the clock waits there


def test_step_is_hours_since_start_wrapped() -> None:
    clock = SimClock(random.Random(1), START, now_fn=None)
    assert clock.step_at(START) == 1
    assert clock.step_at(START + timedelta(hours=1, minutes=5)) == 2
    assert clock.step_at(START + timedelta(hours=PAYSIM_STEPS - 1)) == PAYSIM_STEPS
    assert clock.step_at(START + timedelta(hours=PAYSIM_STEPS)) == 1
    assert clock.step_at(START - timedelta(hours=3)) == 1


def test_clock_rejects_bad_input() -> None:
    with pytest.raises(ValueError):
        SimClock(random.Random(1), datetime(2026, 1, 1))  # naive
    with pytest.raises(ValueError):
        SimClock(random.Random(1), START, mean_gap_seconds=0)


# -- scenarios ------------------------------------------------------------------------------------


def _planner(**mix: float) -> ScenarioPlanner:
    return ScenarioPlanner(
        random.Random(5), AccountPool(random.Random(6), size=50), ScenarioMix(**mix)
    )


def test_mix_validates_probabilities() -> None:
    with pytest.raises(ValueError):
        ScenarioMix(ato_drain=1.5)
    with pytest.raises(ValueError):
        ScenarioMix(card_testing=-0.1)


def test_ato_drain_plan() -> None:
    plan = _planner().ato_drain()
    transfer, cash_out = plan
    assert transfer.type == "TRANSFER" and cash_out.type == "CASH_OUT"
    assert transfer.dest == cash_out.orig  # the mule cashes out
    assert transfer.orig != transfer.dest
    assert 3600.0 <= cash_out.offset_seconds <= 6840.0
    assert transfer.amount is None and cash_out.amount is None


def test_card_testing_plan() -> None:
    plan = _planner().card_testing()
    assert 8 <= len(plan) <= 15
    assert {p.type for p in plan} == {"PAYMENT"}
    assert len({p.orig for p in plan}) == 1
    assert all(p.amount is not None and 1.0 <= p.amount <= 20.0 for p in plan)
    offsets = [p.offset_seconds for p in plan]
    assert offsets == sorted(offsets) and offsets[-1] <= 15 * 60


def test_velocity_spike_plan() -> None:
    plan = _planner().velocity_spike()
    assert 10 <= len(plan) <= 20
    assert len({p.orig for p in plan}) == 1
    for p in plan:
        if p.type == "TRANSFER":
            assert p.dest.startswith("C") and p.dest != p.orig
        else:
            assert p.dest.startswith("M")


def test_maybe_start_follows_the_mix() -> None:
    assert _planner(ato_drain=0, card_testing=0, velocity_spike=0).maybe_start() == []
    assert _planner(ato_drain=1.0).maybe_start()[0].scenario == "ato_drain"
    only_cards = _planner(ato_drain=0, card_testing=1.0)
    assert only_cards.maybe_start()[0].scenario == "card_testing"
    only_velocity = _planner(ato_drain=0, card_testing=0, velocity_spike=1.0)
    assert only_velocity.maybe_start()[0].scenario == "velocity_spike"


# -- combined generator ---------------------------------------------------------------------------


def _generator(seed: int = 42, **mix: float) -> TributaryGenerator:
    return TributaryGenerator(
        seed=seed, pool_size=200, start=START, now_fn=None, mix=ScenarioMix(**mix)
    )


def test_same_seed_same_events() -> None:
    a, b = _generator(), _generator()
    for _ in range(500):
        assert a.next_event() == b.next_event()


def test_events_are_valid_shaped() -> None:
    gen = _generator()
    ids = set()
    for _ in range(3_000):
        event = gen.next_event()
        tx = event.transaction
        ids.add(tx["transaction_id"])
        assert tx["type"] in {"CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"}
        assert tx["amount"] >= 0 and tx["oldbalanceOrg"] >= 0 and tx["oldbalanceDest"] >= 0
        assert 1 <= tx["step"] <= PAYSIM_STEPS
        assert tx["schema_version"] == 1
        assert tx["nameOrig"].startswith("C")
        if event.source != "base":
            assert event.is_fraud
    assert len(ids) == 3_000
    assert all(a.balance >= 0 for a in gen.pool.accounts)


def test_paysim_drain_empties_a_real_account() -> None:
    gen = _generator(ato_drain=0, card_testing=0, velocity_spike=0)
    for _ in range(5_000):
        event = gen.next_event()
        if event.source == "paysim_drain":
            tx = event.transaction
            assert tx["amount"] == tx["oldbalanceOrg"] > 0
            assert gen.pool.get(tx["nameOrig"]) is not None
            return
    pytest.fail("no PaySim drain fraud in 5,000 events")


def test_ato_drain_transfer_then_cash_out_of_same_amount() -> None:
    gen = _generator(ato_drain=0.01, card_testing=0, velocity_spike=0)
    transfers: dict[str, tuple[float, datetime]] = {}
    for _ in range(20_000):
        event = gen.next_event()
        tx = event.transaction
        if event.source != "ato_drain":
            continue
        if tx["type"] == "TRANSFER":
            transfers[tx["nameDest"]] = (tx["amount"], tx["event_time"])
        elif tx["nameOrig"] in transfers:
            amount, sent_at = transfers[tx["nameOrig"]]
            assert tx["type"] == "CASH_OUT"
            assert tx["amount"] >= amount * 0.9  # the mule cashes out (at least) what it got
            assert timedelta(hours=1) <= tx["event_time"] - sent_at <= timedelta(hours=2)
            return
    pytest.fail("no completed ATO drain chain in 20,000 events")


def test_transfer_moves_money_between_pool_accounts() -> None:
    gen = _generator(ato_drain=0, card_testing=0, velocity_spike=0)
    for _ in range(5_000):
        before = {a.account_id: a.balance for a in gen.pool.accounts}
        event = gen.next_event()
        tx = event.transaction
        if event.source == "base" and tx["type"] == "TRANSFER":
            assert tx["oldbalanceOrg"] == before[tx["nameOrig"]]
            assert tx["oldbalanceDest"] == before[tx["nameDest"]]
            assert gen.pool.get(tx["nameDest"]).balance == pytest.approx(  # type: ignore[union-attr]
                before[tx["nameDest"]] + tx["amount"]
            )
            return
    pytest.fail("no base TRANSFER in 5,000 events")


def test_unaffordable_scenario_transactions_are_skipped() -> None:
    gen = _generator(card_testing=1.0, ato_drain=0)
    for account in gen.pool.accounts:
        account.balance = 0.0
    for _ in range(200):
        gen.next_event()
        for account in gen.pool.accounts:
            account.balance = 0.0  # keep everyone broke
    assert gen.counts.get("scenario_skipped", 0) > 0


def test_default_start_is_lookback_before_now() -> None:
    fixed = datetime(2026, 12, 7, 15, 30, tzinfo=UTC)
    gen = TributaryGenerator(seed=1, pool_size=10, now_fn=lambda: fixed)
    assert gen.clock.start == datetime(2026, 11, 7, 15, 0, tzinfo=UTC)
    assert gen.pending_scenario_events == 0
