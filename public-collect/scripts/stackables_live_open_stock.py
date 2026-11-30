#!/usr/bin/env python3
"""Filter calendar-open stackables by Gamma event.closed=false (live proxy)."""

from __future__ import annotations

import argparse
import json
import random
import time
import urllib.error
import urllib.request
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

UA = "emmett-public-collect/stackables-live-open/0.1"
GAMMA = "https://gamma-api.polymarket.com"


def http_get(url: str, timeout: float = 30.0) -> object:
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    last: Exception | None = None
    for attempt in range(5):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            last = exc
            if exc.code not in {408, 429, 500, 502, 503, 504}:
                raise
            time.sleep(min(20.0, 1.5**attempt + random.random()))
        except (TimeoutError, urllib.error.URLError) as exc:
            last = exc
            time.sleep(min(20.0, 1.5**attempt + random.random()))
    assert last is not None
    raise last


def event_end_ts(e: dict) -> int | None:
    ee = e.get("event_end")
    if ee is None or ee == "":
        return None
    if isinstance(ee, (int, float)):
        return int(ee)
    try:
        return int(datetime.fromisoformat(str(ee).replace("Z", "+00:00")).timestamp())
    except ValueError:
        return None


def open_by_event(path: Path, asof: int) -> tuple[dict[str, float], dict[str, set[str]], float, int]:
    best: dict[tuple[str, str], float] = {}
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            e = json.loads(line)
            form = int(e["form_ts"] or 0)
            if form <= 0:
                continue
            cands: list[int] = []
            if e.get("end_ts") is not None:
                cands.append(int(e["end_ts"]))
            ee = event_end_ts(e)
            if ee is not None:
                cands.append(ee)
            end = min(cands) if cands else asof
            if not (form <= asof < end):
                continue
            key = (e["wallet"].lower(), e["event_slug"])
            q = float(e["form_q"])
            best[key] = max(best.get(key, 0.0), q)
    by: dict[str, float] = defaultdict(float)
    ws: dict[str, set[str]] = defaultdict(set)
    for (w, ev), q in best.items():
        by[ev] += q
        ws[ev].add(w)
    return dict(by), dict(ws), sum(best.values()), len(best)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--a2", type=Path, required=True)
    ap.add_argument("--b1", type=Path, required=True)
    ap.add_argument("--c2", type=Path, required=True)
    ap.add_argument("--output", type=Path, required=True)
    args = ap.parse_args()

    asof = int(datetime.now(tz=timezone.utc).timestamp())
    cache: dict[str, dict] = {}

    def gamma_meta(slug: str) -> dict:
        if slug in cache:
            return cache[slug]
        try:
            data = http_get(f"{GAMMA}/events?slug={slug}")
            if not isinstance(data, list) or not data:
                cache[slug] = {"closed": None, "error": "missing"}
            else:
                e = data[0]
                cache[slug] = {
                    "closed": bool(e.get("closed")),
                    "active": e.get("active"),
                    "volume": float(e.get("volume") or 0),
                }
        except Exception as exc:  # noqa: BLE001
            cache[slug] = {"closed": None, "error": str(exc)}
        time.sleep(0.03)
        return cache[slug]

    out: dict = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "asof_ts": asof,
        "families": {},
    }
    for fam, path in (("A2", args.a2), ("B1", args.b1), ("C2", args.c2)):
        by, ws, tot, nsets = open_by_event(path, asof)
        live_q = 0.0
        closed_q = 0.0
        unknown_q = 0.0
        live_w: set[str] = set()
        live_events: list[dict] = []
        slugs = sorted(by.keys(), key=lambda s: -by[s])
        print(f"{fam} open_events={len(slugs)} calendar_q={tot:.0f}", flush=True)
        for i, slug in enumerate(slugs, start=1):
            g = gamma_meta(slug)
            if g.get("closed") is False:
                live_q += by[slug]
                live_w |= ws[slug]
                live_events.append(
                    {"event_slug": slug, "form_q": by[slug], "wallets": len(ws[slug]), **g}
                )
            elif g.get("closed") is True:
                closed_q += by[slug]
            else:
                unknown_q += by[slug]
            if i % 50 == 0:
                print(f"  {fam} {i}/{len(slugs)} live_q={live_q:.0f}", flush=True)
        out["families"][fam] = {
            "calendar_open_form_q": tot,
            "calendar_open_sets": nsets,
            "gamma_live_form_q": live_q,
            "gamma_live_events": len(live_events),
            "gamma_live_wallets": len(live_w),
            "gamma_closed_form_q": closed_q,
            "gamma_unknown_form_q": unknown_q,
            "top_live": sorted(live_events, key=lambda r: -r["form_q"])[:20],
        }
        print(f"{fam} LIVE={live_q:.0f} CLOSED={closed_q:.0f}", flush=True)

    out["combined_gamma_live_form_q_sum"] = sum(
        out["families"][f]["gamma_live_form_q"] for f in out["families"]
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"wrote": str(args.output), "live_sum": out["combined_gamma_live_form_q_sum"]}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
