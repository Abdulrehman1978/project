"""Measure the memory of running Tributary containers and save a raw result file.

Usage (via `make mem`):
    uv run python scripts/measure_memory.py --label idle-core --samples 6 --interval 10

Writes results/resources/<label>-<UTC timestamp>.json with every raw `docker stats` line, the
summary, and the hardware/software it ran on (AGENTS.md rule 5: numbers need a raw file).
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from tributary.common.resources import ContainerSample, parse_stats_line, summarize

NAME_PREFIX = "tributary-"


def _run(*args: str) -> str:
    return subprocess.run(args, check=True, capture_output=True, text=True).stdout.strip()


def _try(*args: str) -> str:
    try:
        return _run(*args)
    except (OSError, subprocess.CalledProcessError) as exc:
        return f"unavailable ({exc.__class__.__name__})"


def _cpu_model() -> str:
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or "unknown"


def _meminfo_total_kib() -> int | None:
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                return int(line.split()[1])
    except OSError:
        pass
    return None


def _hardware() -> dict[str, Any]:
    kib = _meminfo_total_kib()
    return {
        "cpu_model": _cpu_model(),
        "logical_cpus_visible": os.cpu_count(),
        "os_mem_total_mib": round(kib / 1024, 1) if kib else None,
        "kernel": platform.release(),
        "docker_server_version": _try("docker", "version", "--format", "{{.Server.Version}}"),
        "docker_vm_mem_total_bytes": _try("docker", "info", "--format", "{{.MemTotal}}"),
        "docker_vm_cpus": _try("docker", "info", "--format", "{{.NCPU}}"),
    }


def _sample() -> tuple[list[str], list[ContainerSample]]:
    out = _run("docker", "stats", "--no-stream", "--format", "{{json .}}")
    lines = [ln for ln in out.splitlines() if ln.strip()]
    ours = [ln for ln in lines if json.loads(ln)["Name"].startswith(NAME_PREFIX)]
    return ours, [parse_stats_line(ln) for ln in ours]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--label", default="idle-core", help="what was running, e.g. idle-core")
    parser.add_argument("--samples", type=int, default=6)
    parser.add_argument("--interval", type=float, default=10.0, help="seconds between samples")
    parser.add_argument("--out", type=Path, default=Path("results/resources"))
    args = parser.parse_args()

    raw: list[dict[str, Any]] = []
    rounds: list[list[ContainerSample]] = []
    for i in range(args.samples):
        lines, samples = _sample()
        if not samples:
            msg = f"no running containers named {NAME_PREFIX}*; run `make up` first"
            print(msg, file=sys.stderr)
            return 1
        raw.append({"taken_at": datetime.now(UTC).isoformat(), "lines": lines})
        rounds.append(samples)
        if i < args.samples - 1:
            time.sleep(args.interval)

    names = sorted({s.name for r in rounds for s in r})
    images = {n: _try("docker", "inspect", "--format", "{{.Config.Image}}", n) for n in names}
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    report = {
        "label": args.label,
        "measured_at": stamp,
        "command": " ".join(sys.argv),
        "git_commit": _try("git", "rev-parse", "HEAD"),
        "git_dirty": bool(_try("git", "status", "--porcelain")),
        "sample_interval_seconds": args.interval,
        "hardware": _hardware(),
        "images": images,
        "summary": summarize(rounds),
        "raw": raw,
    }
    args.out.mkdir(parents=True, exist_ok=True)
    path = args.out / f"{args.label}-{stamp}.json"
    path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    summary = report["summary"]
    for name, c in summary["containers"].items():
        print(f"{name:32} mean {c['mem_mean_mib']:8.1f} MiB  max {c['mem_max_mib']:8.1f} MiB")
    print(
        f"{'TOTAL':32} mean {summary['total_mem_mean_mib']:8.1f} MiB  "
        f"max {summary['total_mem_max_mib']:8.1f} MiB  "
        f"(budget {summary['budget_mib']} MiB, within: {summary['within_budget']})"
    )
    print(f"saved {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
