"""Shared fixtures (helpers live in tests/fakes.py so tests can import them)."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from fakes import make_transaction


@pytest.fixture
def transaction() -> dict[str, Any]:
    return make_transaction()


@pytest.fixture(scope="session")
def trained_model_dir(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Path]:
    """A small model trained once per test session (2,000 rows, a few seconds)."""
    from tributary.model_service.train import train

    out = tmp_path_factory.mktemp("model")
    train(rows=2_000, seed=7, out_dir=out)
    yield out
