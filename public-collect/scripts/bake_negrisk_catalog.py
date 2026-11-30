#!/usr/bin/env python3
"""Bake NegRisk event_specs via Gamma /events/keyset (open + closed)."""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

UA = "emmett-public-collect/bake-negrisk/0.1"
GAMMA = "https://gamma-api.polymarket.com"

# Import package helpers when run from tools/public-collect.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from public_collect.negrisk_detect import event_spec_from_gamma  # noqa: E402
from public_collect.tasks.polymarket_negrisk_bags import spec_to_dict  # noqa: E402


def http_get(url: str, params: dict | None = None, timeout: float = 60.0) -> object:
    if params:
        url = f"{url}?{urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})}"
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    last: Exception | None = None
    for attempt in range(8):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            last = exc
            if exc.code not in {408, 429, 500, 502, 503, 504}:
                raise
            time.sleep(min(30.0, 1.6**attempt + random.random()))
        except (TimeoutError, urllib.error.URLError) as exc:
            last = exc
            time.sleep(min(30.0, 1.6**attempt + random.random()))
    assert last is not None
    raise last


def page_negrisk_events(*, closed: bool, max_events: int, min_outcomes: int) -> list[dict]:
    out: list[dict] = []
    seen: set[str] = set()
    cursor: str | None = None
    pages = 0
    while len(out) < max_events:
        params: dict = {"limit": 100, "closed": str(closed).lower()}
        if cursor:
            params["after_cursor"] = cursor
        data = http_get(f"{GAMMA}/events/keyset", params)
        if not isinstance(data, dict):
            break
        events = data.get("events") or []
        if not isinstance(events, list) or not events:
            break
        for event in events:
            if not isinstance(event, dict) or not event.get("negRisk"):
                continue
            slug = str(event.get("slug") or "")
            if not slug or slug in seen:
                continue
            markets = event.get("markets") or []
            if len(markets) < min_outcomes:
                continue
            # Skip archived-only noise unless markets still usable.
            seen.add(slug)
            out.append(event)
            if len(out) >= max_events:
                break
        pages += 1
        if pages % 25 == 0:
            print(
                f"keyset closed={closed} pages={pages} negrisk={len(out)}",
                flush=True,
            )
        nxt = data.get("next_cursor")
        if not nxt or nxt == cursor:
            break
        cursor = str(nxt)
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--output", required=True, help="full bags config JSON")
    ap.add_argument("--max-events", type=int, default=50_000)
    ap.add_argument("--min-outcomes", type=int, default=3)
    ap.add_argument("--minimum-q", default="10")
    args = ap.parse_args()

    events: list[dict] = []
    seen: set[str] = set()
    for closed in (False, True):
        batch = page_negrisk_events(
            closed=closed, max_events=args.max_events, min_outcomes=args.min_outcomes
        )
        for event in batch:
            slug = str(event.get("slug") or "")
            if slug and slug not in seen:
                seen.add(slug)
                events.append(event)
        print(f"after closed={closed} unique_negrisk={len(events)}", flush=True)

    specs = []
    for event in events:
        spec = event_spec_from_gamma(event)
        if spec is not None:
            specs.append(spec_to_dict(spec))
    print(f"baked specs={len(specs)} from events={len(events)}", flush=True)

    config = {
        "activity_mode": "always",
        "activity_limit": 0,
        "classify_exit": True,
        "minimum_q": str(args.minimum_q),
        "require_edge": False,
        "include_closed": True,
        "min_outcomes": args.min_outcomes,
        "event_specs": specs,
        "event_slug_count": len(specs),
    }
    out = Path(args.output)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(config, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {out} bytes={out.stat().st_size}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
