"""A small fixed-window rate limiter, per client IP (ADR-0007).

Sentinel limits each client IP to "200/minute" by default. This copies that behavior without a
new dependency: the count of requests per client resets at the start of every window.
A fixed window allows up to 2x the limit across a window boundary; that is acceptable here
(same trade-off as Sentinel's default limiter) and keeps the code easy to explain.
"""

from __future__ import annotations

import re
import threading
import time
from collections.abc import Callable

_UNITS = {"second": 1, "minute": 60, "hour": 3600, "day": 86400}
_SPEC = re.compile(r"^\s*(\d+)\s*/\s*(second|minute|hour|day)\s*$")


def parse_limit(spec: str) -> tuple[int, int]:
    """'200/minute' -> (200, 60)."""
    match = _SPEC.match(spec)
    if match is None:
        raise ValueError(f"invalid rate limit {spec!r}; expected e.g. '200/minute'")
    count = int(match.group(1))
    if count < 1:
        raise ValueError("rate limit count must be >= 1")
    return count, _UNITS[match.group(2)]


class FixedWindowLimiter:
    def __init__(self, spec: str, clock: Callable[[], float] = time.monotonic) -> None:
        self.limit, self.window_seconds = parse_limit(spec)
        self._clock = clock
        self._lock = threading.Lock()
        self._window_start: dict[str, float] = {}
        self._count: dict[str, int] = {}

    def allow(self, client: str) -> bool:
        """Count one request for `client`; False once the window's limit is exceeded."""
        now = self._clock()
        with self._lock:
            start = self._window_start.get(client)
            if start is None or now - start >= self.window_seconds:
                self._window_start[client] = now
                self._count[client] = 0
            self._count[client] += 1
            return self._count[client] <= self.limit
