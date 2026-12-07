"""Wall-clock helper (injected as `now_fn` so tests can fix the time)."""

from __future__ import annotations

from datetime import UTC, datetime


def utc_now() -> datetime:
    return datetime.now(UTC)
