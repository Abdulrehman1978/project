# ADR-0004: Local environment decisions made at C0 kickoff

## Status
Accepted (2026-12-07, Phase C0). Records the answers to the C0 kickoff questions (AGENTS.md section 0: "ask, and
record the answer as an ADR"), updated for the standalone change in commit `b686deb`.

## Context
Before writing code, four questions were open: where the GitHub repo lives, how much of the compose file to
build in C0, how the scorer reaches its model API, and which settings library to use. The kickoff pack was then
changed so Tributary is standalone, with Sentinel only an optional back end (phase C8a).

## Decisions

### 1. Compose profiles are added in the phase that fills them
C0 defines only the `core` profile, with real services: Kafka (KRaft), Schema Registry, Redis, Postgres.
`model-service` and the pipeline stages join `core` in C1; `batch` (Airflow) arrives in C4, `obs` (Prometheus,
Grafana, exporters) in C5, `faults` (Toxiproxy) in C6. There is **no** `sentinel` profile: Sentinel is started
from its own repository when it is used at all (C8a).
*Rejected:* empty placeholder profiles now. They would look like features that exist (AGENTS.md rule 4).

### 2. The scorer reaches its model by URL; the default is Tributary's own model service
`TRIBUTARY_MODEL_URL` defaults to `http://model-service:8000` on the compose network, and
`TRIBUTARY_MODEL_BACKEND` is `tributary` or `sentinel`. Switching to Sentinel (C8a) is a configuration change:
`TRIBUTARY_MODEL_URL=http://host.docker.internal:8000`, `TRIBUTARY_MODEL_BACKEND=sentinel`. The client timeout
(`TRIBUTARY_MODEL_TIMEOUT_SECONDS`, default 6 s) must be greater than the server's 5 s timeout. This is checked
when the settings load, so the client never gives up before the server can answer with its own 504.

### 3. Settings use `pydantic-settings`
It is part of the Pydantic v2 ecosystem (Pydantic's own settings package, split out in v2), so no new
technology family is introduced. It gives typed, validated environment variables with the `TRIBUTARY_` prefix
and keeps secrets as `SecretStr` (hidden from `repr` and logs).

### 4. Repository
GitHub repository `Abdulrehman1978/tributary`, created by the owner as `project` and renamed during C0, before
branch protection and before many links pointed at it. Public, so branch protection works on the free plan.
In C0, changes reached `main` only through a pull request with required CI checks. **Superseded by ADR-0005**
from Phase C1: commits go directly to `main` after review, gated by a local pre-push hook.

## Consequences
### Positive
- Tributary builds, tests and runs with Sentinel absent. The same scorer code serves both back ends.
- Nothing in the compose file pretends to exist before it is built.
- Misconfiguration (bad port, bad timeout, unknown back end) fails at start-up with a clear message.

### Negative / trade-offs
- The compose file grows phase by phase, so commands like `make up PROFILES="core obs"` only work once that
  profile exists.
- Host ports must keep avoiding Sentinel's (5432, 5000, 8000, 9000, 9001) so both stacks can run together in C8a.

## Plain-English summary
We only add parts of the Docker setup when we actually build them, so nothing is a placeholder. The scorer finds
its model through a single URL setting. By default that is Tributary's own model service, and pointing it at
Sentinel later is a configuration change, not a code change. Settings are loaded and checked by one typed class,
so a wrong value stops the service at start-up instead of failing later. The code lives in a public GitHub repo
and changes go through pull requests.
