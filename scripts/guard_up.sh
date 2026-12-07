#!/usr/bin/env bash
# Pre-flight for `make up`: refuse to start if it would break the RAM rules or obviously fail.
# AGENTS.md section 14: never run Tributary at the same time as Sentinel's kind cluster.
set -euo pipefail

cd "$(dirname "$0")/.."

if ! docker info >/dev/null 2>&1; then
    echo "ERROR: Docker is not running. Start Docker Desktop (WSL2 integration on) and retry." >&2
    exit 1
fi

if [ -n "$(docker ps --filter name=sentinel-control-plane -q)" ]; then
    echo "ERROR: Sentinel's kind cluster (sentinel-control-plane) is running." >&2
    echo "       It needs ~5-7 GB; Tributary must not run beside it. Stop it first:" >&2
    echo "       docker stop sentinel-control-plane" >&2
    exit 1
fi

if [ ! -f .env ]; then
    echo "ERROR: .env is missing. Create it from the template and set a password:" >&2
    echo "       cp .env.example .env" >&2
    exit 1
fi
