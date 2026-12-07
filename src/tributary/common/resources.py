"""Parse `docker stats` output and summarise memory use against the project's RAM budget.

Used by `scripts/measure_memory.py` (`make mem`). Kept here, as plain functions, so the
parsing (the error-prone part: "512.3MiB / 1GiB") is unit-tested.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from statistics import mean
from typing import Any

# AGENTS.md section 14: "Tributary core <= 3 GB RAM". We read GB as decimal (3,000,000,000
# bytes), which is the stricter reading (3 GiB would allow ~221 MB more).
CORE_BUDGET_BYTES = 3_000_000_000

_UNITS = {
    "B": 1,
    "KB": 1000,
    "MB": 1000**2,
    "GB": 1000**3,
    "TB": 1000**4,
    "KIB": 1024,
    "MIB": 1024**2,
    "GIB": 1024**3,
    "TIB": 1024**4,
}
_SIZE_RE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*([A-Za-z]+)\s*$")


def parse_size(text: str) -> int:
    """Convert a docker size string such as '512.3MiB', '1GiB' or '20kB' to bytes."""
    match = _SIZE_RE.match(text)
    if match is None:
        raise ValueError(f"not a size: {text!r}")
    number, unit = match.groups()
    factor = _UNITS.get(unit.upper())
    if factor is None:
        raise ValueError(f"unknown unit {unit!r} in {text!r}")
    return round(float(number) * factor)


@dataclass(frozen=True)
class ContainerSample:
    """One container's resource use at one moment."""

    name: str
    mem_bytes: int
    limit_bytes: int
    cpu_percent: float
    pids: int


def parse_stats_line(line: str) -> ContainerSample:
    """Parse one line of `docker stats --no-stream --format '{{json .}}'`."""
    row = json.loads(line)
    used, _, limit = row["MemUsage"].partition("/")
    if not limit:
        raise ValueError(f"unexpected MemUsage {row['MemUsage']!r}")
    return ContainerSample(
        name=row["Name"],
        mem_bytes=parse_size(used),
        limit_bytes=parse_size(limit),
        cpu_percent=float(row["CPUPerc"].rstrip("%")),
        pids=int(row["PIDs"]),
    )


def _mib(value: float) -> float:
    return round(value / 1024**2, 1)


def summarize(
    rounds: list[list[ContainerSample]], budget_bytes: int = CORE_BUDGET_BYTES
) -> dict[str, Any]:
    """Summarise several sampling rounds (each round = all containers at one moment).

    The total is computed per round and then averaged/maximised, so the peak total is a value
    that really occurred, not the sum of each container's separate peak.
    """
    if not rounds or any(not r for r in rounds):
        raise ValueError("need at least one non-empty sampling round")

    names = sorted({s.name for r in rounds for s in r})
    containers: dict[str, dict[str, float]] = {}
    for name in names:
        samples = [s for r in rounds for s in r if s.name == name]
        containers[name] = {
            "mem_mean_mib": _mib(mean(s.mem_bytes for s in samples)),
            "mem_max_mib": _mib(max(s.mem_bytes for s in samples)),
            "limit_mib": _mib(samples[-1].limit_bytes),
            "cpu_mean_percent": round(mean(s.cpu_percent for s in samples), 2),
            "samples": len(samples),
        }

    totals = [sum(s.mem_bytes for s in r) for r in rounds]
    total_max = max(totals)
    return {
        "containers": containers,
        "total_mem_mean_mib": _mib(mean(totals)),
        "total_mem_max_mib": _mib(total_max),
        "total_limit_mib": _mib(sum(s.limit_bytes for s in rounds[-1])),
        "budget_mib": _mib(budget_bytes),
        "within_budget": total_max <= budget_bytes,
        "rounds": len(rounds),
    }
