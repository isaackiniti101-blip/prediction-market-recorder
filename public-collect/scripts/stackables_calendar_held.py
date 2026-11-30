#!/usr/bin/env python3
"""Calendar CapitalHeld(t) for stackables — Clock B twin of NegRisk bags study.

For each UTC week, sum collapsed max form_q of episodes open at week-end
(still complete between form_ts and end_ts / asof).
"""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path


def load_best_episodes(path: Path) -> list[dict]:
    best: dict[tuple[str, str], dict] = {}
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            e = json.loads(line)
            key = (e["wallet"].lower(), e["event_slug"])
            q = float(e["form_q"])
            if key not in best or q > float(best[key]["form_q"]):
                best[key] = e
    return list(best.values())


def week_end_ts(year: int, week: int) -> int:
    # ISO week: Monday start; use Sunday 23:59 UTC as week-end proxy
    monday = datetime.fromisocalendar(year, week, 1).replace(tzinfo=timezone.utc)
    sunday = datetime.fromisocalendar(year, week, 7).replace(
        hour=23, minute=59, second=59, tzinfo=timezone.utc
    )
    return int(sunday.timestamp())


def _event_end_ts(e: dict) -> int | None:
    ee = e.get("event_end")
    if ee is None or ee == "":
        return None
    if isinstance(ee, (int, float)):
        return int(ee)
    try:
        return int(datetime.fromisoformat(str(ee).replace("Z", "+00:00")).timestamp())
    except ValueError:
        return None


def calendar_held(episodes: list[dict], *, asof_ts: int) -> list[dict]:
    # Discover week range from forms
    forms = [int(e["form_ts"]) for e in episodes if e.get("form_ts")]
    if not forms:
        return []
    t0 = min(forms)
    t1 = asof_ts
    y0, w0, _ = datetime.fromtimestamp(t0, tz=timezone.utc).isocalendar()
    y1, w1, _ = datetime.fromtimestamp(t1, tz=timezone.utc).isocalendar()

    weeks: list[tuple[int, int]] = []
    y, w = y0, w0
    while (y, w) <= (y1, w1):
        weeks.append((y, w))
        w += 1
        # ISO weeks per year: 52 or 53
        max_w = datetime(y, 12, 28, tzinfo=timezone.utc).isocalendar()[1]
        if w > max_w:
            y += 1
            w = 1

    rows = []
    for y, w in weeks:
        te = week_end_ts(y, w)
        if te > asof_ts:
            te = asof_ts
        held = 0.0
        n = 0
        wallets: set[str] = set()
        for e in episodes:
            form = int(e["form_ts"] or 0)
            if form <= 0 or form > te:
                continue
            # Effective unwind: sell/redeem end_ts, else listed event_end, else asof
            candidates: list[int] = []
            if e.get("end_ts") is not None:
                candidates.append(int(e["end_ts"]))
            ee = _event_end_ts(e)
            if ee is not None:
                candidates.append(ee)
            end_i = min(candidates) if candidates else asof_ts
            if form <= te < end_i:
                held += float(e["form_q"])
                n += 1
                wallets.add(e["wallet"].lower())
        rows.append(
            {
                "year_week": f"{y}-W{w:02d}",
                "week_end_ts": te,
                "open_sets": n,
                "capital_held_form_q": held,
                "wallets": len(wallets),
            }
        )
    return rows


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--a2", type=Path, required=True)
    ap.add_argument("--b1", type=Path, required=True)
    ap.add_argument("--c2", type=Path, required=True)
    ap.add_argument("--output", type=Path, required=True)
    args = ap.parse_args()

    asof = int(datetime.now(tz=timezone.utc).timestamp())
    families = {
        "A2": load_best_episodes(args.a2),
        "B1": load_best_episodes(args.b1),
        "C2": load_best_episodes(args.c2),
    }

    # Combined: for each (wallet,event) keep max form_q across families
    combined_best: dict[tuple[str, str], dict] = {}
    for fam, eps in families.items():
        for e in eps:
            key = (e["wallet"].lower(), e["event_slug"])
            q = float(e["form_q"])
            if key not in combined_best or q > float(combined_best[key]["form_q"]):
                row = dict(e)
                row["_family"] = fam
                combined_best[key] = row

    out = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "asof_ts": asof,
        "method": "week_end_open_collapsed_form_q",
        "note": (
            "Clock B CapitalHeld(t) twin for stackables. Uses collapsed "
            "(wallet,event) max form_q; open if form_ts <= week_end < "
            "min(end_ts, event_end) (event_end closes resolved markets even when "
            "activity history was censored still-open)."
        ),
        "by_family": {fam: calendar_held(eps, asof_ts=asof) for fam, eps in families.items()},
        "combined": calendar_held(list(combined_best.values()), asof_ts=asof),
    }

    # peaks
    peaks = {}
    for fam, rows in out["by_family"].items():
        if rows:
            peak = max(rows, key=lambda r: r["capital_held_form_q"])
            peaks[fam] = peak
    if out["combined"]:
        peaks["combined"] = max(out["combined"], key=lambda r: r["capital_held_form_q"])
    out["peaks"] = peaks

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"wrote": str(args.output), "peaks": peaks}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
