# ADR-0007: Built-in model service: Sentinel's API, a small deterministic model, own rate limiter

## Status
Accepted (2026-12-07, Phase C1).

## Context
Tributary must score transactions without Sentinel (AGENTS.md rule 14, §8.7), but through the same API, so
Sentinel can later replace it by changing one URL (C8a). Model work itself is a non-goal: the model is a
dependency of the pipeline, not the product.

## Decisions

### API: a copy of Sentinel's contract
`POST /v1/predict`, `POST /v1/predict:batch`, `GET /v1/model`, `/readyz`, `/healthz`, `/metrics`. It has the
same request schema (`extra="forbid"`, allowed types, `>= 0` amounts, 1..64-character IDs, `step >= 1` only),
the same response fields, RFC 7807 errors, and the same status codes: 400 for a batch over 500, 413 for a body
over 64 KB, 422 for invalid input (one bad item rejects the batch), 429, 500, 503 and 504. Defaults equal
Sentinel's: 200/minute per client IP, 64 KB, 5 s, 500 items. `tests/contract/` checks all of this in-process,
and against the live container in CI.

### Model: HistGradientBoostingClassifier on stateless features
The features are amount, log amount, both balances, two ratios, zero-balance flags, "drains the account", hour
of day (`step % 24`) and one-hot type, the same kind of features Sentinel uses. One function computes them for
training and serving. Tributary's stateful features (C3) drive the rules fallback; they are not model inputs.

### Training: deterministic and recorded
`make train-model` generates 200,000 events with the generator (seed 42, fixed start time, no wall clock).
The data is split 70/15/15 with a seeded permutation, the threshold is chosen for maximum F1 on the validation
split, and metrics are reported on the untouched test split. `models/model_card.json` records the seed, row
count, data SHA-256, split, fraud rate, threshold, test PR-AUC, precision and recall, and library versions.
A unit test trains twice and requires an identical card and identical predictions. The artifact (~0.7 MB) is
committed.

### Rate limiting: a ~30-line fixed-window limiter, not a new dependency
Sentinel uses `slowapi`. Rather than add a library (rule 11), a per-client-IP fixed window is implemented and
unit-tested. Like most fixed-window limiters, it can allow up to twice the limit across a window boundary.

## Consequences
### Positive
- Tributary builds, tests and demos alone. The scorer code is the same for both back ends.
- The model is reproducible from one command, and its card is evidence.

### Negative / trade-offs
- **The test metrics are not a meaningful model result.** On generated data the fraud is easy to separate.
  `models/model_card.json` (seed 42, 200,000 rows, test split of 30,000) gives:
  - PR-AUC 0.998, and at the threshold, precision 0.9985 and recall 0.971.
  - By fraud source, the drains (PaySim and ATO) and card testing are all caught (recall 1.0), because they have
    tell-tale amounts: the whole balance, or a payment of 1–20.
  - Only velocity spikes are partly missed (100 of 140, recall 0.714): those transactions look ordinary on
    their own.

  This is a property of the synthetic generator, not evidence of a good model. Per-account history (C3) is what
  can detect velocity, and C3 must measure, not assume, how much it adds.
- `joblib` uses pickle, so the service only loads the artifact built in this repo.
- The image is about 760 MB, because of scikit-learn and SciPy, which every service shares (ADR-0008).

## Plain-English summary
Tributary ships its own small fraud model behind an API that copies Sentinel's exactly, so the pipeline runs
without Sentinel but can switch to it later by changing one setting. The model is a standard gradient-boosting
classifier, trained with a fixed seed. Training is fully reproducible, and every result is written to a model
card. Its very high test score comes from easy synthetic data, not from clever modeling. The one kind of fraud
it partly misses, a sudden burst of ordinary-looking transactions, needs per-account history, which is what the
pipeline adds in phase C3.
