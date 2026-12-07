# ADR-0008: One container image for every Tributary service

## Status
Accepted (2026-12-07, Phase C1).

## Context
C1 adds eight Python containers: init, migrate, model-service, generator, validator, enricher, scorer, sink and
label-sink (nine with the one-shot jobs). They share almost all of their code and dependencies. Disk is limited:
Docker's virtual disk only grows, with a ~40 GB cap.

## Options considered
- **One image per service** with only that service's dependencies. Smaller images, but many Dockerfiles to keep
  in step, and the shared layers are stored once anyway.
- **One image, different commands.** One Dockerfile and one build; every container runs `tributary <command>`.

## Decision
One multi-stage `Dockerfile`:
- **Build stage:** `uv sync --locked --no-dev`, with dependencies in a cached layer before the source.
- **Runtime stage:** `python:3.11.18-slim-trixie` with only the virtualenv, `schemas/` and `models/`.
- Runs as uid 10001, never root.
- In compose, each service sets `command:`. Every app container is `read_only` with a 16 MB tmpfs at `/tmp` (for
  the heartbeat file), has `no-new-privileges`, and has its own `mem_limit`: 192 MB, or 384 MB for the model
  service.
- Healthchecks:
  - Stages write a heartbeat file every loop; `python -m tributary.common.health` fails if it is older than
    60 s.
  - The model service and the generator are checked over HTTP.

## Consequences
### Positive
- One build, one image to scan (Trivy in C7), and identical dependencies everywhere.
- Each stage still runs, scales and fails in its own container (ADR-0002).

### Negative / trade-offs
- Each container carries scikit-learn even though only the model service needs it. That costs disk (one shared
  ~760 MB image), not memory: modules that are never imported are never loaded. Measured memory per stage is
  52–68 MiB under load (`results/resources/load-core-c1-10k-200ps-20261207T124548Z.json`).

## Plain-English summary
All of Tributary's services are built from one Docker image, and each container just runs a different command.
That keeps one recipe to maintain and one image to security-scan, while every service still runs and fails on
its own. The image is larger than a single service needs, but the shared image is stored only once. Unused
libraries take disk space, not memory.
