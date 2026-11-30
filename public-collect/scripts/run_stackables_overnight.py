#!/usr/bin/env python3
"""Regenerate overnight stackables ablation JSONs (local merges; no fleet)."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = Path(__file__).resolve().parent
DATA = ROOT / "data"
PY = sys.executable


def run(args: list[str]) -> None:
    print("+", " ".join(args), flush=True)
    subprocess.check_call(args, cwd=str(ROOT))


def main() -> int:
    run(
        [
            PY,
            str(SCRIPTS / "ablate_stackables_overnight.py"),
            "--a2",
            str(DATA / "stackables-merged-v2/episodes.jsonl"),
            "--b1",
            str(DATA / "stackables-merged-b1/episodes.jsonl"),
            "--c2",
            str(DATA / "stackables-merged-c2/episodes.jsonl"),
            "--output",
            str(DATA / "stackables-overnight-ablations.json"),
        ]
    )
    run(
        [
            PY,
            str(SCRIPTS / "stackables_calendar_held.py"),
            "--a2",
            str(DATA / "stackables-merged-v2/episodes.jsonl"),
            "--b1",
            str(DATA / "stackables-merged-b1/episodes.jsonl"),
            "--c2",
            str(DATA / "stackables-merged-c2/episodes.jsonl"),
            "--output",
            str(DATA / "stackables-calendar-held.json"),
        ]
    )
    print(
        "Core overnight ablations regenerated. "
        "Optional network probes: stackables_lift_factor.py / "
        "stackables_sample_expand.py / stackables_dual_leg_probe.py",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
