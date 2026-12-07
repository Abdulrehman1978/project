"""Account pool: a fixed set of customer accounts with skewed activity and persistent balances.

Sentinel's generator draws account IDs uniformly from ~1M values, so an account almost never
repeats and per-account features would always be empty (AGENTS.md section 8.1). Here a small
pool (default 5,000) is used, with Zipf-like activity: account at rank k is picked with weight
1 / k**s, so a few accounts are very busy and most are quiet. s = 0.8 keeps the busiest account at a
few percent of all picks (2-6%, checked in tests/unit/test_generator.py), so one partition is busier
but not overloaded; a steeper s concentrates much more traffic on that one account.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from itertools import accumulate

CUSTOMER_ID_BASE = 1_000_000  # customer IDs look like Sentinel's: C1000001 ...
MERCHANT_ID_BASE = 2_000_000  # merchants (not in the pool): M2000001 ...


@dataclass
class Account:
    account_id: str
    balance: float

    def debit(self, amount: float) -> None:
        if amount < 0 or amount > self.balance + 1e-9:
            raise ValueError(f"cannot debit {amount} from {self.account_id} ({self.balance})")
        self.balance = round(max(0.0, self.balance - amount), 2)

    def credit(self, amount: float) -> None:
        if amount < 0:
            raise ValueError("credit must be >= 0")
        self.balance = round(self.balance + amount, 2)


class AccountPool:
    def __init__(self, rng: random.Random, size: int = 5_000, zipf_s: float = 0.8) -> None:
        if size < 2:
            raise ValueError("pool needs at least 2 accounts (transfers need a different receiver)")
        self._rng = rng
        self.accounts = [
            Account(f"C{CUSTOMER_ID_BASE + i + 1}", round(rng.lognormvariate(9.0, 1.2), 2))
            for i in range(size)
        ]
        self._by_id = {a.account_id: a for a in self.accounts}
        weights = [1.0 / (rank**zipf_s) for rank in range(1, size + 1)]
        self._cum_weights = list(accumulate(weights))

    def __len__(self) -> int:
        return len(self.accounts)

    def get(self, account_id: str) -> Account | None:
        return self._by_id.get(account_id)

    def pick(self) -> Account:
        """Activity-weighted pick (busy accounts come up far more often)."""
        return self._rng.choices(self.accounts, cum_weights=self._cum_weights, k=1)[0]

    def pick_other(self, exclude: str) -> Account:
        """Uniform pick of an account different from `exclude` (receivers, mules)."""
        while True:
            account = self.accounts[self._rng.randrange(len(self.accounts))]
            if account.account_id != exclude:
                return account

    def pick_with_balance(self, minimum: float, tries: int = 50) -> Account:
        """Activity-weighted pick of an account holding at least `minimum`.

        If none is found within `tries`, the last pick is topped up (a salary deposit), so the
        call always succeeds and stays deterministic for a given seed.
        """
        account = self.pick()
        for _ in range(tries):
            if account.balance >= minimum:
                return account
            account = self.pick()
        account.credit(round(minimum * self._rng.uniform(1.5, 5.0), 2))
        return account

    def merchant(self) -> str:
        return f"M{MERCHANT_ID_BASE + self._rng.randint(1, 999_999)}"
