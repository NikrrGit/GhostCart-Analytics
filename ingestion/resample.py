"""
Deterministic down-sampler for OTTO clickstream data.

Why this exists
---------------
Full OTTO train.jsonl is ~20 GB. Even a line-count-based "small" copy
(data/raw/train_small.jsonl, 1.9 GB / 1 M sessions / ~100 M events) is too
large to iterate on during development on an 8 GB Intel Mac -- the Spark
micro-batch loop would take hours per run.

This script produces a development-sized sample at data/otto_sample.jsonl by
taking every Nth session from the raw file. Default N=100, which yields
~10 000 sessions / ~1 M events / ~20 MB -- a dataset the full pipeline can
chew through in minutes, fast enough for iteration.

Statistical properties preserved
--------------------------------
Because we sample at the session granularity (not event), every session is
kept intact -- the within-session event ordering, time gaps, and
click/cart/order ratios are untouched. Only the *number* of sessions shrinks.

Reproducibility
---------------
Deterministic -- same input always produces the same output. No random seed
to worry about.

Usage
-----
    python ingestion/resample.py                     # default: every 100th session
    SAMPLE_EVERY=10 python ingestion/resample.py     # bigger sample (~100k sessions)
    SAMPLE_EVERY=1000 python ingestion/resample.py   # tiny sample (~1k sessions)
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

INPUT_PATH = Path(os.getenv("OTTO_INPUT", "data/raw/train_small.jsonl"))
OUTPUT_PATH = Path(os.getenv("OTTO_OUTPUT", "data/otto_sample.jsonl"))
SAMPLE_EVERY = int(os.getenv("SAMPLE_EVERY", "100"))
LOG_EVERY_SESSIONS = 1000


def human_bytes(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def main() -> int:
    if not INPUT_PATH.exists():
        print(f"ERROR: input file not found: {INPUT_PATH}", file=sys.stderr)
        return 1

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)

    input_size = INPUT_PATH.stat().st_size
    print(f"Input : {INPUT_PATH} ({human_bytes(input_size)})")
    print(f"Output: {OUTPUT_PATH}")
    print(f"Keeping every {SAMPLE_EVERY}th session")
    print("-" * 60)

    read_sessions = 0
    kept_sessions = 0
    kept_events = 0
    start = time.time()

    with INPUT_PATH.open("r", encoding="utf-8") as fin, \
         OUTPUT_PATH.open("w", encoding="utf-8") as fout:

        for line in fin:
            if read_sessions % SAMPLE_EVERY == 0:
                # Parse only when we intend to keep, to save CPU on skipped lines.
                try:
                    session = json.loads(line)
                except json.JSONDecodeError:
                    # Malformed line -- skip but count as read so the stride stays stable.
                    read_sessions += 1
                    continue

                fout.write(line if line.endswith("\n") else line + "\n")
                kept_sessions += 1
                kept_events += len(session.get("events", []))

            read_sessions += 1

            if read_sessions % (LOG_EVERY_SESSIONS * SAMPLE_EVERY) == 0:
                elapsed = time.time() - start
                rate = read_sessions / elapsed if elapsed > 0 else 0
                print(
                    f"  read {read_sessions:>9,} sessions  "
                    f"kept {kept_sessions:>7,}  "
                    f"events {kept_events:>10,}  "
                    f"({rate:,.0f} sessions/s)"
                )

    elapsed = time.time() - start
    output_size = OUTPUT_PATH.stat().st_size

    print("-" * 60)
    print(f"Done in {elapsed:.1f}s")
    print(f"Read   : {read_sessions:,} sessions")
    print(f"Kept   : {kept_sessions:,} sessions ({kept_sessions / read_sessions:.2%})")
    print(f"Events : {kept_events:,}")
    print(f"Output : {human_bytes(output_size)}")
    print(f"Avg events/session: {kept_events / kept_sessions:.1f}" if kept_sessions else "")

    return 0


if __name__ == "__main__":
    sys.exit(main())
