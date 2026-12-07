"""End-to-end smoke test (AGENTS.md section 12): needs the running stack (`make up`).

Produces 1,000 events and asserts 1,000 rows (and 1,000 labels) in Postgres, by running
scripts/happy_path.py. Run with `make e2e`; CI runs it against the compose stack.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from fakes import REPO_ROOT

pytestmark = pytest.mark.e2e


def test_1000_events_land_in_postgres_once_each(tmp_path: Path) -> None:
    # The result file goes to a temp dir: smoke runs are checks, not evidence for results/.
    count = int(os.environ.get("TRIBUTARY_E2E_COUNT", "1000"))
    completed = subprocess.run(  # noqa: S603 - fixed argument list, our own script
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "happy_path.py"),
            "--count",
            str(count),
            "--rate",
            "200",
            "--timeout",
            "240",
            "--out",
            str(tmp_path),
        ],
        capture_output=True,
        text=True,
        check=False,
        cwd=REPO_ROOT,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    summary = json.loads(completed.stdout.strip().splitlines()[-1])
    assert summary["stored"] == count and summary["labelled"] == count
