"""The copied PaySim logic must behave exactly like the reference copy of Sentinel's generator."""

from __future__ import annotations

import importlib.util
import sys
from types import ModuleType

import pytest
from fakes import REPO_ROOT

from tributary.generator.paysim import TransactionGenerator


def _load_reference() -> ModuleType:
    path = REPO_ROOT / "docs" / "reference" / "sentinel_paysim_generator.py"
    spec = importlib.util.spec_from_file_location("sentinel_reference_generator", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    # dataclasses look the module up in sys.modules while the class is being created.
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("seed", [42, 7, 2026])
def test_same_seed_gives_same_first_100_payloads_as_reference(seed: int) -> None:
    reference = _load_reference().TransactionGenerator(seed)
    ours = TransactionGenerator(seed)
    for _ in range(100):
        ref, got = reference.next_transaction(), ours.next_transaction()
        assert got.payload == ref.payload
        assert got.true_label == ref.true_label


def test_drift_modes_match_reference() -> None:
    reference = _load_reference().TransactionGenerator(3)
    ours = TransactionGenerator(3)
    for gen in (reference, ours):
        gen.inject_drift("covariate_shift", amount_multiplier=5.0)
        gen.inject_drift("new_category_rate", new_category_rate=0.5, emit_unseen_literal=True)
    for _ in range(100):
        assert ours.next_transaction().payload == reference.next_transaction().payload
