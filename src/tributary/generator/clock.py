"""Simulated event-time clock and PaySim `step`.

Event times start in the past (default 30 days ago) and advance by random gaps, so per-account
windows (1 h, 24 h, 30 d) have history to look at. The clock never runs ahead of the real clock:
the validator rejects events more than 5 minutes in the future (AGENTS.md section 8.2). Once the
simulation catches up with real time, events carry the current time.

`step` is the PaySim hour (1..743). Sentinel's generator counts steps from 650 and stops at 743
after about 4,650 events; here it is derived from event time and wraps around, so it keeps moving.
"""

from __future__ import annotations

import random
from collections.abc import Callable
from datetime import datetime, timedelta

from tributary.common.clock import utc_now

__all__ = ["PAYSIM_STEPS", "SimClock", "utc_now"]

PAYSIM_STEPS = 743


class SimClock:
    def __init__(
        self,
        rng: random.Random,
        start: datetime,
        mean_gap_seconds: float = 60.0,
        now_fn: Callable[[], datetime] | None = None,
    ) -> None:
        if start.tzinfo is None:
            raise ValueError("start must be timezone-aware (UTC)")
        if mean_gap_seconds <= 0:
            raise ValueError("mean_gap_seconds must be > 0")
        self._rng = rng
        self.start = start
        self.mean_gap_seconds = mean_gap_seconds
        self._now_fn = now_fn
        self.current = start

    def tick(self) -> datetime:
        """Advance by an exponential gap (a Poisson process) and return the new event time."""
        gap = self._rng.expovariate(1.0 / self.mean_gap_seconds)
        candidate = self.current + timedelta(seconds=gap)
        if self._now_fn is not None:
            candidate = min(candidate, self._now_fn())
        self.current = max(self.current, candidate)
        return self.current

    def step_at(self, when: datetime) -> int:
        """PaySim step for an event time: hours since start, wrapped into 1..743."""
        hours = int((when - self.start).total_seconds() // 3600)
        return (max(hours, 0) % PAYSIM_STEPS) + 1
