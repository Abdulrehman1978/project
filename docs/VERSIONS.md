# Pinned versions

Checked on 2026-12-07 (Phase C0) against Docker Hub tags and PyPI (via `uv`). Python versions are locked exactly in
`uv.lock`; the table shows what the lock resolved to. Update this file when a version changes.

## Runtime images (docker-compose.yml)

| Component | Image / tag | Why this one |
|---|---|---|
| Kafka | `apache/kafka:4.4.0` | Official Apache image, latest GA (2026-10-22). KRaft only, no ZooKeeper. The `latest` tag was stale (June), so the tag is pinned explicitly. |
| Schema Registry | `confluentinc/cp-schema-registry:8.4.1` | Latest Confluent Platform release (same digest as `latest` on 2026-11-24). The CP 8.x line uses Kafka 4.x clients, matching the broker. |
| Redis | `redis:7.4.12-alpine` | The spec says Redis 7; 7.4.12 is the newest 7.x patch. Alpine to keep the image small. Note: Redis 7.4+ is RSALv2/SSPL-licensed, which is fine for local, non-hosted use. 7.2.x is the last BSD line if that ever matters. |
| Postgres | `postgres:16.16-alpine` | The spec says Postgres 16 (matches Sentinel); 16.16 is the newest 16.x patch. |
| Tributary services | `tributary:dev`, built from `Dockerfile` on `python:3.11.18-slim-trixie` | Newest 3.11 slim (2026-11-28), same Python as the lock. uv copied from `ghcr.io/astral-sh/uv:0.13.9` (ADR-0008). |

## Python (pyproject.toml / uv.lock)

| Package | Locked | Why |
|---|---|---|
| Python | 3.11 (3.11.18 installed by uv) | Matches Sentinel; `requires-python = ">=3.11,<3.12"` |
| uv | 0.13.9 | Same version locally (WSL) and in CI; `uv_build` backend |
| pydantic | 2.14.4 | Validation (AGENTS.md section 5) |
| pydantic-settings | 2.16.4 | Typed `TRIBUTARY_*` settings (ADR-0004) |
| ruff | 0.17.6 | Lint + format; same as Sentinel |
| mypy | 2.4.1 | Strict type checking, with the pydantic plugin |
| pytest / pytest-cov | 9.2.0 / 7.1.0 | Tests + 80% coverage gate |
| pre-commit | 4.7.0 | Git hooks (ruff and mypy run through `uv run --locked`) |
| confluent-kafka[avro,schemaregistry] | 2.16.2 | Kafka client (librdkafka) + Avro serde + Schema Registry client (AGENTS.md section 5) |
| fastapi / uvicorn[standard] | 0.165.2 / 0.55.0 | Model service and generator control API (AGENTS.md 8.7) |
| httpx | 0.29.0 | Async client from scorer to model API |
| scikit-learn / numpy | 1.9.1 / 2.4.6 | Baseline model (HistGradientBoostingClassifier), training, features (ADR-0007) |
| sqlalchemy / alembic | 2.1.10 / 1.20.1 | Table definitions, idempotent inserts, migrations |
| psycopg[binary] | 3.3.9 | Postgres driver (SQLAlchemy `postgresql+psycopg`) |
| prometheus-client | 0.26.0 | Model service `/metrics` (stage metrics in C5) |

Added in C1 (2026-12-07) with `uv add`; the lock pins every transitive version. Redis client, testcontainers and
hypothesis come with the phases that use them (C2–C3).

## Tooling

| Tool | Version | Where |
|---|---|---|
| pre-commit-hooks | v6.0.0 | `.pre-commit-config.yaml` |
| gitleaks | v8.30.1 | pre-commit hook + CI (pinned binary) |
| actions/checkout | v7.0.1 (SHA-pinned) | CI |
| astral-sh/setup-uv | v10.4.0 (SHA-pinned) | CI |
| Docker Engine / Compose | 29.9.3 / 5.7.0 | Local machine (Docker Desktop on WSL2); not pinned by the repo |
