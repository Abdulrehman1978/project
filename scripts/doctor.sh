#!/usr/bin/env bash
# Tributary "doctor": checks this machine can build and run Tributary (run inside WSL/Linux).
# Exit code: 0 when no check FAILED (warnings are allowed), 1 otherwise.
set -uo pipefail

cd "$(dirname "$0")/.."

GREEN="\033[0;32m"; RED="\033[0;31m"; YELLOW="\033[0;33m"; RESET="\033[0m"
FAILURES=0
WARNINGS=0

pass() { printf "%-30s %bPASS%b  %s\n" "$1" "$GREEN" "$RESET" "$2"; }
warn() { printf "%-30s %bWARN%b  %s\n" "$1" "$YELLOW" "$RESET" "$2"; WARNINGS=$((WARNINGS + 1)); }
fail() { printf "%-30s %bFAIL%b  %s\n" "$1" "$RED" "$RESET" "$2"; FAILURES=$((FAILURES + 1)); }

need_cmd() {
    local cmd="$1" hint="$2"
    if command -v "$cmd" >/dev/null 2>&1; then
        pass "$cmd" "$("$cmd" --version 2>&1 | head -n 1)"
    else
        fail "$cmd" "missing. $hint"
    fi
}

echo "== Platform"
if grep -qi microsoft /proc/version 2>/dev/null; then
    pass "WSL" "$(uname -r)"
elif [ "$(uname -s)" = "Linux" ]; then
    pass "Linux" "$(uname -r)"
else
    fail "platform" "run this inside WSL (Ubuntu) or Linux, not from Windows directly"
fi

echo "== Tools"
need_cmd git "sudo apt install git"
need_cmd make "sudo apt install make"
need_cmd uv "curl -LsSf https://astral.sh/uv/install.sh | sh"
need_cmd docker "install Docker Desktop and enable WSL integration for this distro"
if command -v gitleaks >/dev/null 2>&1; then
    pass "gitleaks" "$(gitleaks version 2>&1 | head -n 1)"
else
    warn "gitleaks" "missing; pre-commit downloads its own copy, CI also scans"
fi
if command -v uv >/dev/null 2>&1; then
    if py="$(uv python find 3.11 2>/dev/null)"; then
        pass "python 3.11 (uv)" "$py"
    else
        warn "python 3.11 (uv)" "not installed yet; 'make install' downloads it (uv python install 3.11)"
    fi
fi

echo "== Repository"
if [ -f .env ]; then
    pass ".env" "present (git-ignored)"
else
    fail ".env" "missing: cp .env.example .env, then set TRIBUTARY_POSTGRES_PASSWORD"
fi
crlf="$(git ls-files --eol 2>/dev/null | awk '$1 ~ /crlf/ {print $NF}')"
if [ -z "$crlf" ]; then
    pass "line endings" "all tracked files are LF in the index"
else
    fail "line endings" "CRLF in the index: $(echo "$crlf" | tr '\n' ' ')"
fi
for f in scripts/*.sh; do
    if grep -q $'\r' "$f"; then
        fail "line endings" "$f has CRLF in the working tree; bash cannot run it"
    fi
done

echo "== Docker"
if docker info >/dev/null 2>&1; then
    pass "docker daemon" "running (server $(docker version --format '{{.Server.Version}}' 2>/dev/null))"
    if docker compose version >/dev/null 2>&1; then
        pass "docker compose" "$(docker compose version --short 2>/dev/null)"
    else
        fail "docker compose" "Compose v2 plugin missing"
    fi
    if [ -n "$(docker ps --filter name=sentinel-control-plane -q)" ]; then
        fail "Sentinel kind cluster" "running; stop it before Tributary (docker stop sentinel-control-plane)"
    else
        pass "Sentinel kind cluster" "not running"
    fi
    vm_bytes="$(docker info --format '{{.MemTotal}}' 2>/dev/null || echo 0)"
    vm_gib="$(awk "BEGIN {printf \"%.1f\", ${vm_bytes}/1024/1024/1024}")"
    if [ "${vm_bytes}" -ge 8000000000 ]; then
        pass "Docker VM memory" "${vm_gib} GiB"
    else
        warn "Docker VM memory" "${vm_gib} GiB; Tributary + Sentinel compose need ~4.5 GB"
    fi
    # Host ports Tributary publishes. A port held by a non-Tributary container is a clash.
    for port in 29092 8081 6379 5433; do
        holder="$(docker ps --format '{{.Names}} {{.Ports}}' | grep -E "[:.]${port}->" | awk '{print $1}' | grep -v '^tributary-' || true)"
        if [ -n "$holder" ]; then
            fail "port ${port}" "already published by container: ${holder}"
        elif command -v ss >/dev/null 2>&1 && ss -ltnH "sport = :${port}" 2>/dev/null | grep -q . \
            && ! docker ps --format '{{.Names}} {{.Ports}}' | grep -E "^tributary-.*[:.]${port}->" -q; then
            fail "port ${port}" "in use by a non-Docker process in this distro"
        else
            pass "port ${port}" "free or used by Tributary (Windows-side processes are not checked)"
        fi
    done
else
    fail "docker daemon" "not running: start Docker Desktop (WSL2 integration on)"
fi

echo "== Memory"
avail_kb="$(awk '/MemAvailable/ {print $2}' /proc/meminfo 2>/dev/null || echo 0)"
avail_gib="$(awk "BEGIN {printf \"%.1f\", ${avail_kb}/1024/1024}")"
if [ "${avail_kb}" -ge 4000000 ]; then
    pass "available RAM" "${avail_gib} GiB"
else
    warn "available RAM" "${avail_gib} GiB; close other stacks before 'make up' (budget: 3 GB core)"
fi

echo
if [ "$FAILURES" -gt 0 ]; then
    printf "%bdoctor: %d failed, %d warnings%b\n" "$RED" "$FAILURES" "$WARNINGS" "$RESET"
    exit 1
fi
printf "%bdoctor: all required checks passed (%d warnings)%b\n" "$GREEN" "$WARNINGS" "$RESET"
