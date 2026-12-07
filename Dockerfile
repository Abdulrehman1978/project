# One image for every Tributary Python service (ADR-0008); compose picks the command.
# Multi-stage: dependencies are installed with uv in the build stage; the runtime stage gets only
# the virtualenv, schemas, migrations and the model artifact, and runs as a non-root user.

FROM ghcr.io/astral-sh/uv:0.13.9 AS uv

FROM python:3.11.18-slim-trixie AS build
COPY --from=uv /uv /bin/uv
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PROJECT_ENVIRONMENT=/app/.venv
WORKDIR /app
# Dependencies first (cached layer), then the project itself.
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --locked --no-dev --no-install-project
COPY src ./src
RUN uv sync --locked --no-dev --no-editable

FROM python:3.11.18-slim-trixie AS runtime
RUN groupadd --gid 10001 tributary \
    && useradd --uid 10001 --gid 10001 --no-create-home --shell /usr/sbin/nologin tributary
WORKDIR /app
COPY --from=build /app/.venv /app/.venv
COPY schemas ./schemas
COPY models ./models
ENV PATH=/app/.venv/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    TRIBUTARY_SCHEMA_DIR=/app/schemas \
    TRIBUTARY_MODEL_SERVICE_MODEL_DIR=/app/models \
    TRIBUTARY_HEARTBEAT_FILE=/tmp/heartbeat
USER 10001:10001
# Overridden per service in docker-compose.yml.
HEALTHCHECK --interval=15s --timeout=5s --start-period=30s --retries=5 \
    CMD ["python", "-m", "tributary.common.health", "/tmp/heartbeat", "60"]
ENTRYPOINT ["tributary"]
CMD ["--help"]
