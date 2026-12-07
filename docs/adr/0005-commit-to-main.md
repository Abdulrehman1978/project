# ADR-0005: Commit directly to `main` after review (no feature branches or PRs)

## Status
Accepted (2026-12-07, start of Phase C1). Supersedes the branch/PR part of AGENTS.md rule 2 and the
repository part of ADR-0004.

## Context
C0 used a feature branch and a pull request (#1), with branch protection that required a PR and four CI checks,
even for admins. This is a solo project built in small phases. The owner decided that per-phase branches and PRs
add process without adding review, and asked for commits to go straight to `main` after thorough review.

## Options considered
- **Keep branches + PRs.** CI gates every change before it reaches `main`, but costs a branch, a PR and a merge
  for every phase, with no second reviewer.
- **Remove branch protection entirely.** Simplest, but also allows force-pushes and deleting `main`.
- **Keep protection, let admins bypass it, and gate locally.** Direct pushes by the owner work. Force-pushes
  and branch deletion stay blocked. CI still runs on every push to `main`, and a local pre-push hook runs the
  gate *before* the push.

## Decision
The third option:
- Branch protection on `main` stays (required checks, no force-push, no deletion), with
  `enforce_admins = false`, so the owner can push directly.
- `.pre-commit-config.yaml` installs a **pre-push** hook that runs `make lint test`. A failing gate stops the push.
- Review before every commit: the full diff is read, `make lint test` passes, and the integration/e2e tests for
  the area pass. One logical change per Conventional Commit, as before.
- CI keeps running on every push to `main`. A red CI run on `main` is fixed immediately, with a new commit,
  never a force-push.

## Consequences
### Positive
- Less ceremony per change; history stays linear and small-grained.
- The repo still can't lose history (no force-push, no deletion).

### Negative / trade-offs
- CI now runs *after* a commit lands, not before. A broken commit can reach `main` if the local gate misses
  something (e.g. Docker-based jobs the hook does not run). Mitigation: run the relevant e2e/contract checks
  locally before pushing a change that touches them.
- No PR description per phase. The phase summary lives in `docs/learning/phase-CN.md` and the commit messages.

## Plain-English summary
Instead of opening a pull request for every phase, changes are committed straight to the main branch, but only
after the full checks pass on the laptop. A git hook runs those checks automatically before every push. GitHub
still protects the branch from being rewritten or deleted, and still runs CI after each push. The trade-off is
that CI catches problems after they land rather than before, so local checks matter more.
