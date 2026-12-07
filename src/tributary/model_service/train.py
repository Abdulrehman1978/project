"""Train the baseline model on generator data with a fixed seed (`make train-model`).

Deterministic: the same seed and row count give the same data hash, the same model card and the
same predictions (tests/unit/test_train.py). Steps:
1. Generate `rows` events with TributaryGenerator from a fixed start time (no wall clock).
2. Compute the stateless features; split 70% train / 15% validation / 15% test with a seeded
   permutation.
3. Fit a HistGradientBoostingClassifier (no early stopping, fixed random_state).
4. Pick the decision threshold that maximizes F1 on the validation split.
5. Report PR-AUC, precision and recall at that threshold on the untouched test split.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import numpy.typing as npt
import sklearn
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import average_precision_score, precision_recall_curve

from tributary.generator.core import TributaryGenerator
from tributary.model_service.features import FEATURE_NAMES, feature_matrix
from tributary.model_service.model import CARD_FILE, MODEL_FILE

MODEL_NAME = "tributary-fraud-model"
TRAINING_START = datetime(2026, 1, 1, tzinfo=UTC)
HYPERPARAMETERS: dict[str, Any] = {
    "max_iter": 200,
    "learning_rate": 0.1,
    "max_leaf_nodes": 31,
    "early_stopping": False,
}


def generate_dataset(
    rows: int, seed: int
) -> tuple[npt.NDArray[np.float64], npt.NDArray[np.int64], list[str]]:
    """Features, labels, and each row's source ("base", "paysim_drain" or a scenario name)."""
    generator = TributaryGenerator(seed=seed, start=TRAINING_START, now_fn=None)
    transactions = []
    labels = []
    sources = []
    for _ in range(rows):
        event = generator.next_event()
        transactions.append(event.transaction)
        labels.append(int(event.is_fraud))
        sources.append(event.source)
    return feature_matrix(transactions), np.asarray(labels, dtype=np.int64), sources


def recall_by_source(
    sources: list[str], y: npt.NDArray[np.int64], predicted: npt.NDArray[np.bool_]
) -> dict[str, dict[str, float | int]]:
    """For each source of fraud, how many of its fraud rows were caught."""
    result: dict[str, dict[str, float | int]] = {}
    for source in sorted(set(sources)):
        mask = (np.asarray(sources) == source) & (y == 1)
        total = int(np.sum(mask))
        if total:
            caught = int(np.sum(predicted & mask))
            result[source] = {
                "fraud_rows": total,
                "caught": caught,
                "recall": round(caught / total, 4),
            }
    return result


def data_hash(x: npt.NDArray[np.float64], y: npt.NDArray[np.int64]) -> str:
    digest = hashlib.sha256()
    digest.update(np.ascontiguousarray(x).tobytes())
    digest.update(np.ascontiguousarray(y).tobytes())
    return digest.hexdigest()


def best_f1_threshold(y: npt.NDArray[np.int64], scores: npt.NDArray[np.float64]) -> float:
    precision, recall, thresholds = precision_recall_curve(y, scores)
    # precision/recall have one more entry than thresholds; drop the last (recall=0) point.
    p, r = precision[:-1], recall[:-1]
    f1 = np.divide(2 * p * r, p + r, out=np.zeros_like(p), where=(p + r) > 0)
    return float(thresholds[int(np.argmax(f1))])


def train(rows: int = 200_000, seed: int = 42, out_dir: str | Path = "models") -> dict[str, Any]:
    if rows < 1_000:
        raise ValueError("need at least 1,000 rows for a 70/15/15 split")
    x, y, row_sources = generate_dataset(rows, seed)
    sources = {s: row_sources.count(s) for s in sorted(set(row_sources))}
    order = np.random.default_rng(seed).permutation(rows)
    n_train, n_val = int(rows * 0.70), int(rows * 0.15)
    train_idx = order[:n_train]
    val_idx = order[n_train : n_train + n_val]
    test_idx = order[n_train + n_val :]

    model = HistGradientBoostingClassifier(random_state=seed, **HYPERPARAMETERS)
    model.fit(x[train_idx], y[train_idx])

    threshold = best_f1_threshold(y[val_idx], model.predict_proba(x[val_idx])[:, 1])
    test_scores = model.predict_proba(x[test_idx])[:, 1]
    test_pred = test_scores >= threshold
    y_test = y[test_idx]
    true_pos = int(np.sum(test_pred & (y_test == 1)))
    precision = true_pos / max(1, int(np.sum(test_pred)))
    recall = true_pos / max(1, int(np.sum(y_test == 1)))

    digest = data_hash(x, y)
    card: dict[str, Any] = {
        "model_name": MODEL_NAME,
        "model_version": f"hgb-{digest[:12]}",
        "model_run_id": digest[:32],
        "algorithm": "sklearn.ensemble.HistGradientBoostingClassifier",
        "hyperparameters": HYPERPARAMETERS,
        "seed": seed,
        "rows": rows,
        "split": {"train": n_train, "validation": n_val, "test": int(len(test_idx))},
        "fraud_rate": round(float(np.mean(y)), 6),
        "events_by_source": sources,
        "threshold": round(threshold, 6),
        "threshold_rule": "max F1 on the validation split",
        "test_pr_auc": round(float(average_precision_score(y_test, test_scores)), 6),
        "test_precision_at_threshold": round(precision, 6),
        "test_recall_at_threshold": round(recall, 6),
        "test_recall_by_fraud_source": recall_by_source(
            [row_sources[i] for i in test_idx], y_test, test_pred
        ),
        "features": list(FEATURE_NAMES),
        "data_sha256": digest,
        "generator": {
            "class": "tributary.generator.core.TributaryGenerator",
            "start": TRAINING_START.isoformat(),
            "defaults": "pool_size=5000, mean_gap_seconds=60, default ScenarioMix",
        },
        "library_versions": {"scikit-learn": sklearn.__version__, "numpy": np.__version__},
        "command": f"tributary model train --rows {rows} --seed {seed}",
    }
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    joblib.dump(model, out / MODEL_FILE)
    (out / CARD_FILE).write_text(
        json.dumps(card, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return card
