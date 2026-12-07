# Tributary — Event-Driven Fraud Streaming Pipeline

> Status: **not started** (kickoff pack only). Phase C0 will replace this README with the real one.

A Kafka pipeline that streams PaySim transactions, adds per-account features in Redis, scores them with
[Sentinel](https://github.com/Abdulrehman1978/sentinel)'s fraud model API, and proves with an automated
fault-injection suite that it survives duplicates, bad data, crashed consumers and a model outage.

## What's in this kickoff pack

| File | Purpose |
|---|---|
| `AGENTS.md` | Master build prompt: rules, architecture, specs, phases C0–C8, acceptance criteria, kickoff prompts |
| `CLAUDE.md` | Loads `AGENTS.md` into Claude Code automatically, plus notes about this Windows/WSL machine |
| `docs/SENTINEL_INTEGRATION.md` | The contract with Sentinel: API, limits, ports, how to run it, data hand-off |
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
   > Read `AGENTS.md`, `CLAUDE.md` and `docs/SENTINEL_INTEGRATION.md` fully. Summarise the project in 5 bullets,
   > list anything ambiguous or risky (especially memory and the Sentinel contract), ask your questions, then show
   > me the Phase C0 plan: files you will create, ADRs you will write, risks. Do not write code until I say
   > "approved".
5. Answer its questions, approve the C0 plan, and work phase by phase.

## Building Tributary and Sentinel in parallel

Two Claude sessions, two repos, one laptop. These rules stop them getting in each other's way.

| Topic | Rule |
|---|---|
| **Ownership** | The Sentinel session only edits `C:\sentinel`. The Tributary session only edits `C:\tributary`. Neither edits the other's repo. |
| **Contract** | `docs/SENTINEL_INTEGRATION.md` (in Tributary) is the interface. A Sentinel change that affects it → tell the Tributary session, which updates the doc and its contract test. A Tributary need from Sentinel → written request you carry to the Sentinel session. |
| **RAM (most important)** | Only one heavy thing at a time. **Sentinel's kind cluster (~5–7 GB) and Tributary (~3 GB + Sentinel's 1.5 GB compose) must never run together.** Coding, unit tests and lint in either project are fine at any time. |
| **Docker** | Both projects share one Docker Desktop. Run `docker ps` before starting a stack; stop the other project's containers first. |
| **Ports** | Sentinel compose uses 5432, 5000, 8000, 9000, 9001. Tributary avoids them (see the integration doc). |
| **Disk** | Docker's disk limit is ~40 GB. Prune build cache after big image work (`docker builder prune`). |
| **Schedule (suggested)** | Weekdays: code + unit tests in both. Cluster evidence runs for Sentinel and load/chaos runs for Tributary on separate days. |
| **Joint demo** | Once both are ready: Tributary streams traffic → turns on drift → Sentinel's drift monitor fires → retrain. Record it in both repos' `results/`. |

## Timeline (about 7 weeks at 10–12 h/week)

C0 foundations (½ wk) → C1 happy path (1) → C2 reliability core (1½) → C3 stateful features + resilient scoring
(1) → C4 Airflow + dbt (1) → C5 observability (½) → C6 fault injection + load (1) → C7 CI, docs, demo (½).
Details and acceptance criteria are in `AGENTS.md` §15.
