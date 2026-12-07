"""Typed runtime configuration, read from `TRIBUTARY_*` environment variables (and `.env`).

Every service builds one `Settings` object at start-up, so a bad value fails fast with a clear
error instead of surfacing later as a confusing connection failure.
"""

from __future__ import annotations

from typing import Literal
from urllib.parse import quote

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# The model API (Tributary's model-service, or optionally Sentinel) aborts a request after 5 s
# (docs/SENTINEL_INTEGRATION.md section 2). Our client timeout must be longer, otherwise we give
# up before the server can answer with its own 504 and we cannot tell the two cases apart.
MODEL_SERVER_TIMEOUT_SECONDS = 5.0

ModelBackend = Literal["tributary", "sentinel"]


class Settings(BaseSettings):
    """Connection settings shared by all Tributary services."""

    model_config = SettingsConfigDict(
        env_prefix="TRIBUTARY_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # Defaults are the addresses seen from the Windows/WSL host. Containers override them
    # (for example TRIBUTARY_KAFKA_BOOTSTRAP_SERVERS=kafka:9092).
    kafka_bootstrap_servers: str = Field(default="localhost:29092", min_length=1)
    schema_registry_url: str = Field(default="http://localhost:8081", min_length=1)
    redis_url: str = Field(default="redis://localhost:6379/0", min_length=1)

    postgres_host: str = Field(default="localhost", min_length=1)
    postgres_port: int = Field(default=5433, ge=1, le=65535)
    postgres_db: str = Field(default="tributary", min_length=1)
    postgres_user: str = Field(default="tributary", min_length=1)
    postgres_password: SecretStr = Field(default=SecretStr(""))

    # Scoring back end (AGENTS.md section 8.4). Default: Tributary's own model-service on the
    # compose network. Optional (phase C8a): Sentinel's API, e.g. http://host.docker.internal:8000.
    model_url: str = Field(default="http://model-service:8000", min_length=1)
    model_backend: ModelBackend = Field(default="tributary")
    model_timeout_seconds: float = Field(default=6.0)
    # The model API rejects bodies over 64 KB with 413 (docs/SENTINEL_INTEGRATION.md section 2).
    model_max_request_bytes: int = Field(default=65_536, ge=1024)

    # Stage loop (AGENTS.md section 8.4: scorer micro-batch N=100, T=200 ms).
    scorer_batch_size: int = Field(default=100, ge=1, le=500)
    stage_batch_size: int = Field(default=500, ge=1, le=10_000)
    poll_timeout_seconds: float = Field(default=0.2, gt=0, le=10)

    schema_dir: str = Field(default="schemas", min_length=1)
    heartbeat_file: str | None = Field(default=None)

    log_level: str = Field(default="INFO")

    @field_validator("model_timeout_seconds")
    @classmethod
    def _timeout_longer_than_server(cls, value: float) -> float:
        if value <= MODEL_SERVER_TIMEOUT_SECONDS:
            raise ValueError(
                f"must be greater than the model server's own timeout "
                f"({MODEL_SERVER_TIMEOUT_SECONDS} s), got {value}"
            )
        return value

    @field_validator("log_level")
    @classmethod
    def _known_log_level(cls, value: str) -> str:
        upper = value.upper()
        if upper not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
            raise ValueError(f"unknown log level {value!r}")
        return upper

    def postgres_dsn(self) -> str:
        """libpq-style URL. Contains the password, so never log it.

        User and password are percent-encoded, so characters such as `@`, `:` or `/` in a
        password cannot break the URL.
        """
        user = quote(self.postgres_user, safe="")
        password = quote(self.postgres_password.get_secret_value(), safe="")
        return (
            f"postgresql://{user}:{password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    def sqlalchemy_url(self) -> str:
        """Same as `postgres_dsn()` but selecting SQLAlchemy's psycopg (v3) driver."""
        return "postgresql+psycopg://" + self.postgres_dsn().removeprefix("postgresql://")
