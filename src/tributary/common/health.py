"""Container healthcheck: `python -m tributary.common.health <heartbeat-file> <max-age-seconds>`.

Exit 0 when the heartbeat file was written within max-age seconds, else 1. A stage that is stuck
(not looping) stops writing the file and is reported unhealthy.
"""

from __future__ import annotations

import sys
import time
from pathlib import Path


def is_fresh(path: Path, max_age: float, now: float | None = None) -> bool:
    try:
        written = float(path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return False
    current = time.time() if now is None else now
    return 0 <= current - written <= max_age


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print("usage: python -m tributary.common.health <file> <max-age-seconds>", file=sys.stderr)
        return 2
    return 0 if is_fresh(Path(argv[0]), float(argv[1])) else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
