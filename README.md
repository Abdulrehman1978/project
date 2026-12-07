# Tributary — Event-Driven Fraud Streaming Pipeline

> Status: **not started** (kickoff pack only). Phase C0 will replace this README with the real one.

A standalone Kafka pipeline that streams PaySim transactions, adds per-account features in Redis, scores them
through a pluggable model service, and proves with an automated fault-injection suite that it survives
duplicates, bad data, crashed consumers and a model outage. It ships its own model service; optionally, it can
score with my [Sentinel](https://github.com/Abdulrehman1978/sentinel) platform's API instead.

## What's in this kickoff pack

| File | Purpose |
|---|---|
| `AGENTS.md` | Master build prompt: rules, architecture, specs, phases C0–C8, acceptance criteria, kickoff prompts |
| `CLAUDE.md` | Loads `AGENTS.md` into Claude Code automatically, plus notes about this Windows/WSL machine |
| `docs/SENTINEL_INTEGRATION.md` | The model-service API contract (required) + the optional Sentinel back end |
| `docs/reference/sentinel_paysim_generator.py` | Reference copy of Sentinel's PaySim generator, adapted in phase C1 |
| `.gitattributes` | Forces LF line endings (Windows tools otherwise write CRLF) |

## How to start (about 10 minutes)

1. **Create the GitHub repo:** an empty **public** repository named `tributary` (public so branch protection is
   enforced on the free plan, as with Sentinel). No README, licence or .gitignore; this pack provides them.
2. **Connect this folder** (`C:\tributary`, already a git repo with this pack committed):
   ```powershell
   git -C C:\tributary remote add origin https://github.com/Abdulrehman1978/tributary.git
   ```
   ```powershell
   git -C C:\tributary push -u origin main
   ```
3. **Open a new Claude Code session** with `C:\tributary` as its folder (a separate project from Sentinel).
4. **Paste the session-start prompt** from `AGENTS.md` §19:
   > Read `AGENTS.md`, `CLAUDE.md` and `docs/SENTINEL_INTEGRATION.md` fully (the last one defines the API contract
   > our model service copies, and the optional Sentinel back end). Summarise the project in 5 bullets, list
   > anything ambiguous or risky (especially memory), ask your questions, then show me the Phase C0 plan: files you
   > will create, ADRs you will write, risks. Do not write code until I say "approved".
5. Answer its questions, approve the C0 plan, and work phase by phase.

## Building Tributary and Sentinel in parallel

The projects are **independent**: neither one's code, tests or CI needs the other. Tributary has its own model
service; connecting to Sentinel is an optional final phase (C8a). Two Claude sessions, two repos, one laptop:

| Topic | Rule |
|---|---|
| **Ownership** | The Sentinel session only touches `C:\sentinel`. The Tributary session only touches `C:\tributary`. |
| **Optional link** | Only in phase C8a, when both are finished. Tributary's model service copies Sentinel's API, so the switch is one setting (`TRIBUTARY_MODEL_URL`). |
| **RAM (most important)** | Only one heavy thing at a time. **Sentinel's kind cluster (~5–7 GB) and Tributary (~3 GB) must never run together.** Coding, unit tests and lint in either project are fine at any time. |
| **Docker** | Both projects share one Docker Desktop. Run `docker ps` before starting a stack; stop the other project's containers first. |
| **Ports** | Sentinel compose uses 5432, 5000, 8000, 9000, 9001. Tributary avoids them (see the integration doc). |
| **Disk** | Docker's disk limit is ~40 GB. Prune build cache after big image work (`docker builder prune`). |
| **Schedule (suggested)** | Weekdays: code + unit tests in both. Cluster evidence runs for Sentinel and load/chaos runs for Tributary on separate days. |
| **Joint demo (optional)** | Once both are ready: Tributary streams traffic → turns on drift → Sentinel's drift monitor fires → retrain. Record it in both repos' `results/`. |

## Timeline (about 7 weeks at 10–12 h/week)

C0 foundations (½ wk) → C1 happy path (1) → C2 reliability core (1½) → C3 stateful features + resilient scoring
(1) → C4 Airflow + dbt (1) → C5 observability (½) → C6 fault injection + load (1) → C7 CI, docs, demo (½)
→ optional C8a Sentinel back end + joint demo (½).
Details and acceptance criteria are in `AGENTS.md` §15.
