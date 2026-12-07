"""End-to-end happy path: produce N events into the running stack, then check Postgres.

Usage (stack running, `make up`):
    uv run python scripts/happy_path.py --count 10000 --rate 200

Passes (exit 0) only if every produced transaction_id is in `transactions` exactly once (the
primary key makes "more than once" impossible, so this checks "all of them, none missing") and
every label reached `labels`. Writes results/e2e/happy-path-<count>-<UTC timestamp>.json with the
counts, end-to-end latency percentiles from the database timestamps, and the hardware.

A fresh seed is used per run (default: the current time), so ids never collide with an earlier run.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg
from confluent_kafka import Producer

from tributary.common import schemas, topics
from tributary.common.config import Settings
from tributary.common.kafka import AvroCodec, producer_config, registry_client
from tributary.generator.core import TributaryGenerator
from tributary.generator.producer import GeneratorProducer, RunControl, produce_count

PERCENTILES_SQL = """
SELECT count(*),
       percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (
           ORDER BY extract(epoch FROM scored_at - produced_at)),
       percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP (
           ORDER BY extract(epoch FROM stored_at - produced_at)),
       min(produced_at), max(stored_at)
FROM transactions WHERE transaction_id = ANY(%s::uuid[])
"""

# Latency per 5-second slice of the run, split by hop, to separate warm-up from steady state.
BUCKETS_SQL = """
WITH run AS (
    SELECT produced_at,
           extract(epoch FROM stored_at - produced_at) AS total,
           extract(epoch FROM enriched_at - produced_at) AS to_enriched,
           extract(epoch FROM scored_at - enriched_at) AS enriched_to_scored,
           extract(epoch FROM stored_at - scored_at) AS scored_to_stored
    FROM transactions WHERE transaction_id = ANY(%s::uuid[])
)
SELECT floor(extract(epoch FROM produced_at - (SELECT min(produced_at) FROM run)) / 5) * 5,
       count(*), avg(total), max(total), avg(to_enriched), avg(enriched_to_scored),
       avg(scored_to_stored)
FROM run GROUP BY 1 ORDER BY 1
"""


def _counts(conn: psycopg.Connection[Any], ids: list[str]) -> tuple[int, int]:
    stored = conn.execute(
        "SELECT count(*) FROM transactions WHERE transaction_id = ANY(%s::uuid[])", (ids,)
    ).fetchone()
    labelled = conn.execute(
        "SELECT count(*) FROM labels WHERE transaction_id = ANY(%s::uuid[])", (ids,)
    ).fetchone()
    if stored is None or labelled is None:
        raise RuntimeError("count(*) returned no row")
    return int(stored[0]), int(labelled[0])


def _hardware() -> dict[str, Any]:
    cpu = "unknown"
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    return {"cpu_model": cpu, "logical_cpus_visible": os.cpu_count(), "kernel": platform.release()}


def run(count: int, rate: float, seed: int, timeout: float, out_dir: Path) -> dict[str, Any]:
    settings = Settings()
    registry = registry_client(settings)
    tx_codec = AvroCodec(
        registry, schemas.load_schema(settings.schema_dir, schemas.TRANSACTION), topics.RAW
    )
    label_codec = AvroCodec(
        registry, schemas.load_schema(settings.schema_dir, schemas.LABEL), topics.LABELS
    )
    producer = Producer(producer_config(settings, "happy-path"))
    generator = TributaryGenerator(seed=seed)
    sender = GeneratorProducer(producer, tx_codec, label_codec, label_delay_seconds=5.0)

    started = time.monotonic()
    ids = produce_count(generator, sender, count, RunControl(rate=rate))
    produce_seconds = time.monotonic() - started
    sender.finish()

    deadline = time.monotonic() + timeout
    stored = labelled = 0
    with psycopg.connect(settings.postgres_dsn(), autocommit=True) as conn:
        while time.monotonic() < deadline:
            stored, labelled = _counts(conn, ids)
            if stored == count and labelled == count:
                break
            time.sleep(1.0)
        drain_seconds = time.monotonic() - started
        row = conn.execute(PERCENTILES_SQL, (ids,)).fetchone()
        by_decision: dict[str, int] = dict(
            conn.execute(
                "SELECT decision, count(*) FROM transactions "
                "WHERE transaction_id = ANY(%s::uuid[]) GROUP BY decision",
                (ids,),
            ).fetchall()
        )
        buckets = [
            {
                "from_s": int(b[0]),
                "events": int(b[1]),
                "avg_total_ms": round(float(b[2]) * 1000, 1),
                "max_total_ms": round(float(b[3]) * 1000, 1),
                "avg_produced_to_enriched_ms": round(float(b[4]) * 1000, 1),
                "avg_enriched_to_scored_ms": round(float(b[5]) * 1000, 1),
                "avg_scored_to_stored_ms": round(float(b[6]) * 1000, 1),
            }
            for b in conn.execute(BUCKETS_SQL, (ids,)).fetchall()
        ]
        versions = [
            r[0]
            for r in conn.execute(
                "SELECT DISTINCT model_version || ' / ' || features_version || ' / ' || scored_by "
                "FROM transactions WHERE transaction_id = ANY(%s::uuid[])",
                (ids,),
            ).fetchall()
        ]
    if row is None:
        raise RuntimeError("percentile query returned no row")
    scored_p, stored_p = row[1] or [None] * 3, row[2] or [None] * 3

    def ms(values: list[float | None]) -> dict[str, float | None]:
        return {
            k: (round(v * 1000, 1) if v is not None else None)
            for k, v in zip(("p50", "p95", "p99"), values, strict=True)
        }

    result: dict[str, Any] = {
        "passed": stored == count and labelled == count and len(set(ids)) == count,
        "command": " ".join(sys.argv),
        "measured_at": datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ"),
        "count": count,
        "target_rate_per_s": rate,
        "seed": seed,
        "produced": len(ids),
        "unique_ids": len(set(ids)),
        "stored": stored,
        "labelled": labelled,
        "fraud_labels_sent": sender.fraud_sent,
        "events_by_source": generator.counts,
        "decisions": by_decision,
        "model_features_scoredby": versions,
        "produce_seconds": round(produce_seconds, 2),
        "achieved_produce_rate_per_s": round(len(ids) / produce_seconds, 1),
        "seconds_until_all_stored": round(drain_seconds, 2),
        "latency_produced_to_scored_ms": ms(scored_p),
        "latency_produced_to_stored_ms": ms(stored_p),
        "latency_by_5s_of_run": buckets,
        "notes": (
            "Latency uses produced_at (generator wall clock) and scored_at/stored_at (container "
            "clocks) on one machine. C1 happy path: features are a stub; no faults injected."
        ),
        "hardware": _hardware(),
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"happy-path-{count}-{result['measured_at']}.json"
    path.write_text(json.dumps(result, indent=2, default=str) + "\n", encoding="utf-8")
    result["result_file"] = str(path)
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=1_000)
    parser.add_argument("--rate", type=float, default=200.0)
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--timeout", type=float, default=300.0, help="seconds to wait for rows")
    parser.add_argument("--out", type=Path, default=Path("results/e2e"))
    args = parser.parse_args()
    seed = args.seed if args.seed is not None else int(time.time())
    result = run(args.count, args.rate, seed, args.timeout, args.out)
    print(json.dumps({k: result[k] for k in ("passed", "stored", "labelled", "result_file")}))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
