"""Unit tests for tributary.common.config."""

from __future__ import annotations

import os
from typing import Any

import pytest
from pydantic import ValidationError

from tributary.common.config import Settings


def make(**overrides: Any) -> Settings:
    # Any: tests deliberately pass raw/invalid values to exercise validation.
    # _env_file=None: never read a developer's real .env during tests.
    return Settings(_env_file=None, **overrides)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in list(os.environ):
        if key.startswith("TRIBUTARY_"):
            monkeypatch.delenv(key)


def test_defaults_match_documented_ports() -> None:
    s = make()
    assert s.kafka_bootstrap_servers == "localhost:29092"
    assert s.schema_registry_url == "http://localhost:8081"
    assert s.redis_url == "redis://localhost:6379/0"
    # 5432 belongs to Sentinel's Postgres (docs/SENTINEL_INTEGRATION.md section 3).
    assert s.postgres_port == 5433
    # Standalone by default: Tributary's own model service, not Sentinel.
    assert s.model_url == "http://model-service:8000"
    assert s.model_backend == "tributary"
    assert s.model_timeout_seconds == 6.0


def test_unknown_model_backend_rejected() -> None:
    with pytest.raises(ValidationError):
        make(model_backend="mlflow")


def test_environment_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TRIBUTARY_KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    monkeypatch.setenv("TRIBUTARY_POSTGRES_PORT", "5432")
    monkeypatch.setenv("TRIBUTARY_LOG_LEVEL", "debug")
    s = make()
    assert s.kafka_bootstrap_servers == "kafka:9092"
    assert s.postgres_port == 5432
    assert s.log_level == "DEBUG"


@pytest.mark.parametrize("timeout", [0.0, 4.9, 5.0])
def test_model_timeout_must_exceed_servers_own(timeout: float) -> None:
    with pytest.raises(ValidationError, match="greater than the model server"):
        make(model_timeout_seconds=timeout)


def test_unknown_log_level_rejected() -> None:
    with pytest.raises(ValidationError, match="unknown log level"):
        make(log_level="LOUD")


@pytest.mark.parametrize("port", [0, 70000])
def test_port_range_enforced(port: int) -> None:
    with pytest.raises(ValidationError):
        make(postgres_port=port)


def test_stage_defaults_and_sqlalchemy_url() -> None:
    s = make(postgres_password="pw")  # noqa: S106 - test value
    assert s.scorer_batch_size == 100 and s.poll_timeout_seconds == 0.2
    assert s.model_max_request_bytes == 65_536
    assert s.sqlalchemy_url() == "postgresql+psycopg://tributary:pw@localhost:5433/tributary"
    with pytest.raises(ValidationError):
        make(scorer_batch_size=501)


def test_password_hidden_in_repr_and_encoded_in_dsn() -> None:
    s = make(postgres_password="p@ss:w/rd")  # noqa: S106 - test value, not a real secret
    assert "p@ss" not in repr(s)
    assert s.postgres_dsn() == "postgresql://tributary:p%40ss%3Aw%2Frd@localhost:5433/tributary"
