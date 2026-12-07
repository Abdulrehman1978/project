## What and why

<!-- One or two sentences. Link the phase (C0-C8) and any ADR. -->

## How it was tested

<!-- Commands you ran and their result. Paste the relevant output. -->

- [ ] `make lint` passes
- [ ] `make test` passes (coverage >= 80%)
- [ ] New behavior has automated tests

## Evidence and docs

- [ ] Any number in docs/README comes from a raw file in `results/` (path: )
- [ ] ADR added or updated for major decisions
- [ ] `docs/KNOWN_LIMITATIONS.md` updated for stubs or known gaps
- [ ] Memory impact measured if containers changed (`make mem`)

## Safety

- [ ] No secrets committed (`.env` stays local; only `.env.example`)
- [ ] Does not modify Sentinel; contract changes are in `docs/SENTINEL_INTEGRATION.md`
