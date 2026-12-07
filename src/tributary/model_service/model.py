"""Loads the trained model and its model card, and scores transactions."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import joblib

from tributary.model_service.features import FEATURE_NAMES, feature_matrix

MODEL_FILE = "model.joblib"
CARD_FILE = "model_card.json"


@dataclass(frozen=True)
class ModelBundle:
    estimator: Any
    card: dict[str, Any]

    @property
    def name(self) -> str:
        return str(self.card["model_name"])

    @property
    def version(self) -> str:
        return str(self.card["model_version"])

    @property
    def run_id(self) -> str:
        return str(self.card["model_run_id"])

    @property
    def threshold(self) -> float:
        return float(self.card["threshold"])

    def predict_proba(self, transactions: Sequence[Mapping[str, Any]]) -> list[float]:
        """Fraud probability for each transaction, in input order."""
        if not transactions:
            return []
        probabilities = self.estimator.predict_proba(feature_matrix(transactions))[:, 1]
        return [float(min(1.0, max(0.0, p))) for p in probabilities]


def load_bundle(model_dir: str | Path) -> ModelBundle:
    """Load model + card, refusing a model trained on a different feature list.

    joblib uses pickle, so only load artifacts produced by `tributary model train` in this repo.
    """
    directory = Path(model_dir)
    card = json.loads((directory / CARD_FILE).read_text(encoding="utf-8"))
    if tuple(card["features"]) != FEATURE_NAMES:
        raise ValueError(
            "model card features do not match tributary.model_service.features.FEATURE_NAMES; "
            "retrain with `make train-model`"
        )
    estimator = joblib.load(directory / MODEL_FILE)
    return ModelBundle(estimator=estimator, card=card)
