"""Unit tests for tributary.common.resources (docker stats parsing and budget summary)."""

from __future__ import annotations

import json

import pytest

from tributary.common.resources import (
    CORE_BUDGET_BYTES,
    ContainerSample,
    parse_size,
    parse_stats_line,
    summarize,
)


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("0B", 0),
        ("512B", 512),
        ("20kB", 20_000),
        ("1.5MB", 1_500_000),
        ("1KiB", 1024),
        ("512.5MiB", 537_395_200),
        ("1GiB", 1024**3),
        (" 2.0 GiB ", 2 * 1024**3),
    ],
)
def test_parse_size(text: str, expected: int) -> None:
    assert parse_size(text) == expected


@pytest.mark.parametrize("text", ["", "MiB", "12", "1.2.3MiB", "5 parsecs"])
def test_parse_size_rejects_garbage(text: str) -> None:
    with pytest.raises(ValueError):
        parse_size(text)


def _line(name: str, used: str, limit: str = "1GiB", cpu: str = "1.50%", pids: str = "30") -> str:
    return json.dumps({"Name": name, "MemUsage": f"{used} / {limit}", "CPUPerc": cpu, "PIDs": pids})


def test_parse_stats_line() -> None:
    sample = parse_stats_line(_line("tributary-kafka", "600MiB"))
    assert sample == ContainerSample(
        name="tributary-kafka",
        mem_bytes=600 * 1024**2,
        limit_bytes=1024**3,
        cpu_percent=1.5,
        pids=30,
    )


def test_parse_stats_line_without_limit_is_an_error() -> None:
    bad = json.dumps({"Name": "x", "MemUsage": "600MiB", "CPUPerc": "0%", "PIDs": "1"})
    with pytest.raises(ValueError, match="MemUsage"):
        parse_stats_line(bad)


def _s(name: str, mib: int) -> ContainerSample:
    return ContainerSample(name, mib * 1024**2, 1024**3, 1.0, 10)


def test_summarize_peak_total_is_a_real_round_not_sum_of_peaks() -> None:
    rounds = [
        [_s("a", 100), _s("b", 300)],  # total 400
        [_s("a", 200), _s("b", 100)],  # total 300
    ]
    summary = summarize(rounds)
    assert summary["containers"]["a"]["mem_max_mib"] == 200.0
    assert summary["containers"]["b"]["mem_max_mib"] == 300.0
    # Sum of separate peaks would be 500; the real peak total is 400.
    assert summary["total_mem_max_mib"] == 400.0
    assert summary["total_mem_mean_mib"] == 350.0
    assert summary["total_limit_mib"] == 2048.0
    assert summary["within_budget"] is True
    assert summary["rounds"] == 2


def test_summarize_flags_budget_breach() -> None:
    over = CORE_BUDGET_BYTES // 1024**2 + 1
    summary = summarize([[_s("a", over)]])
    assert summary["within_budget"] is False


def test_summarize_needs_data() -> None:
    with pytest.raises(ValueError):
        summarize([])
    with pytest.raises(ValueError):
        summarize([[]])
