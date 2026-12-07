# CLAUDE.md

@AGENTS.md

## Working notes for Claude Code on this machine

- `AGENTS.md` is the source of truth. `docs/SENTINEL_INTEGRATION.md` defines the model-service API contract;
  the Sentinel back end it describes is optional (phase C8a). Tributary must work with Sentinel absent.
- Windows 10 + WSL2 (Ubuntu-24.04). Run Python tooling (`uv`, `make`, `pytest`) **inside WSL** on
  `/mnt/c/tributary`. Running `uv` from Windows can break a WSL-created `.venv`.
- From PowerShell, multi-word `bash -lc "..."` commands get mangled by quoting. Write a small script file and run
  `wsl -d Ubuntu-24.04 -- bash /path/to/script.sh` instead.
- Files written from Windows tools must keep **LF** line endings (check `.gitattributes`).
- The user wants you to run commands yourself rather than hand over steps. Still confirm before deleting
  volumes or data, force-pushing, or merging to `main`.
- Before starting containers, check that Sentinel's kind cluster is not running:
  `docker ps --filter name=sentinel-control-plane -q` must be empty.
- Do not read from or edit `C:\sentinel`: Sentinel is built in a separate session, and Tributary must not depend
  on it. Everything needed from Sentinel is already copied into `docs/`.
