#!/usr/bin/env python3
"""Bake C2 double-chance stackable cover groups from Gamma sports events.

A "double chance" bet covers two of the three outcomes of a 1X2 match (Home
win / Draw / Away win). On Polymarket a 1X2 match is published as an event with
three binary Yes/No markets (one per outcome), typically negRisk:

    "Will A beat B?"                 -> Yes/No   (A win)
    "Will A vs B end in a draw?"     -> Yes/No   (Draw)
    "Will B beat A?"                 -> Yes/No   (B win)

Polymarket does not list standalone "1X" / "X2" double-chance markets, so the
cover is synthesised from the NO tokens of the two *win* markets (the draw is
the shared/overlap outcome):

    leg no_win_low  = NO token of one win market  (= that team does NOT win
                      = Draw or the other team wins)
    leg no_win_high = NO token of the other win market

Holding both together pays a $1 floor in every outcome and $2 on the draw:

    * A wins : NO(A win)=$0, NO(B win)=$1                 -> $1
    * Draw   : NO(A win)=$1, NO(B win)=$1                 -> $2
    * B wins : NO(A win)=$1, NO(B win)=$0                 -> $1

This is exactly the 1X + X2 double-chance payoff (1X = NO(B win) = Home-or-Draw,
X2 = NO(A win) = Draw-or-Away). It is floor-bearing iff the three outcomes are
mutually exclusive and exhaustive, so a group is only emitted for events with
*exactly* one draw market and *exactly* two other Yes/No win markets.

Unlike the A1/A2/A3/B1 bakes this catalog intentionally KEEPS negRisk events:
1X2 draw markets only exist as negRisk multi-outcome events, and the two-asset
min-balance reconstruction is agnostic to negRisk.

Legs are ordered [no_win_low, no_win_high]; downstream reconstruction treats
this as the same two-asset min-balance check as A1/A2/A3/B1.

Output: data/stackables_catalog_c2.json with kind=C2_double_chance only.

C1 (handicap + moneyline, e.g. "Team +1.5 YES" + "Team loses YES") is NOT
shipped. Polymarket sports spread/handicap markets cannot be reliably parsed
from titles for a floor-bearing pair: their outcomes are team-labelled
("Ravens"/"Bengals", "Vitality"/"Spirit") rather than Yes/No, the handicap unit
varies (points vs rounds vs maps), the lines are inconsistent (e.g. "beat by 6
or more", "-7.5", "-3.5"), and there is no cleanly paired moneyline "loses"
market in the same event. Any C1 catalog would rest on brittle title heuristics,
so it is intentionally omitted rather than forced.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import re
import sys
import urllib.parse
from pathlib import Path
from typing import Any


def _load_base():
    """Reuse http_get / yes_no_tokens from the sibling A2 bake script."""
    path = Path(__file__).resolve().parent / "bake_stackables_catalog.py"
    spec = importlib.util.spec_from_file_location("bake_stackables_catalog", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


BASE = _load_base()
GAMMA = BASE.GAMMA

# A market is the "draw" outcome of a 1X2 event. "Draw (1-1)?", "end in a draw",
# "match drawn", "... tie?" all match; win markets ("Will A beat B?") do not.
DRAW_RE = re.compile(r"\bdraw(?:n)?\b|\btie(?:d|s)?\b", re.I)


def _event_meta(event: dict[str, Any]) -> tuple[str, str, str | None]:
    slug = str(event.get("slug") or "")
    title = str(event.get("title") or slug)
    end_date = event.get("endDate") or event.get("end_date") or event.get("endDateIso")
    return slug, title, (str(end_date) if end_date else None)


def groups_c2(event: dict[str, Any]) -> list[dict[str, Any]]:
    """NO(win A) + NO(win B) for a clean 1X2 event, overlapping on the draw.

    Only clean three-way events are accepted: exactly one Yes/No draw market and
    exactly two Yes/No win markets. Anything else (extra prop markets, missing
    tokens, team-labelled outcomes) is skipped so no ambiguous/non-floor group
    is ever emitted.
    """
    slug, title, end_date = _event_meta(event)

    draw: tuple[str, str, str] | None = None  # (no_token, yes_token, question)
    wins: list[tuple[str, str, str]] = []      # (no_token, yes_token, question)
    n_yesno = 0
    for market in event.get("markets") or []:
        if not isinstance(market, dict):
            continue
        q = str(market.get("question") or "")
        yes_t, no_t = BASE.yes_no_tokens(market)
        if not yes_t or not no_t:
            # Non Yes/No market (e.g. team-labelled moneyline, totals) — a clean
            # 1X2 event has none of these, so its presence disqualifies the event.
            continue
        n_yesno += 1
        if DRAW_RE.search(q):
            if draw is not None:
                return []  # more than one draw market -> not a clean 1X2
            draw = (no_t, yes_t, q)
        else:
            wins.append((no_t, yes_t, q))

    # Require the canonical shape: exactly one draw + exactly two win markets and
    # no other Yes/No markets in the event.
    if draw is None or len(wins) != 2 or n_yesno != 3:
        return []

    (no_a, _yes_a, q_a), (no_b, _yes_b, q_b) = wins
    _draw_no, _draw_yes, q_draw = draw
    gid = f"{slug}|dc"
    return [
        {
            "group_id": gid,
            "kind": "C2_double_chance",
            "event_slug": slug,
            "event_title": title,
            "end_date": end_date,
            # No natural numeric bounds for a double chance; use 0/1 so the
            # study loader's low<high contract holds. Reconstruction ignores
            # the values and only uses min of the two leg balances.
            "low_threshold": 0.0,
            "high_threshold": 1.0,
            "legs": [
                {
                    "role": "no_win_low",
                    "asset": no_a,
                    "question": q_a,
                    "covers": "draw + opponent win (NO of this win market)",
                },
                {
                    "role": "no_win_high",
                    "asset": no_b,
                    "question": q_b,
                    "covers": "draw + opponent win (NO of this win market)",
                },
            ],
            "overlap_outcome": "draw",
            "draw_question": q_draw,
            "floor_units": 1,
            "max_units": 2,
        }
    ]


# ---------------------------------------------------------------------------
# Discovery (KEEPS negRisk, unlike bake_stackables_catalog.page_events)
# ---------------------------------------------------------------------------
def page_events_any(*, closed: bool, max_events: int, max_pages: int) -> list[dict]:
    """Keyset page over events without filtering negRisk (1X2 events are negRisk)."""
    out: list[dict] = []
    seen: set[str] = set()
    cursor: str | None = None
    pages = 0
    while len(out) < max_events and pages < max_pages:
        params: dict = {"limit": 100, "closed": str(closed).lower()}
        if cursor:
            params["after_cursor"] = cursor
        data = BASE.http_get(f"{GAMMA}/events/keyset", params)
        events = data.get("events") or []
        if not events:
            break
        for event in events:
            if not isinstance(event, dict):
                continue
            slug = str(event.get("slug") or "")
            if not slug or slug in seen:
                continue
            markets = event.get("markets") or []
            if len(markets) < 3:
                continue
            seen.add(slug)
            out.append(event)
            if len(out) >= max_events:
                break
        pages += 1
        if pages % 25 == 0:
            print(f"keyset closed={closed} pages={pages} candidates={len(out)}", flush=True)
        nxt = data.get("next_cursor")
        if not nxt or nxt == cursor:
            break
        cursor = str(nxt)
    return out


def search_events_any(queries: list[str], *, label: str = "search") -> list[dict]:
    """Public-search discovery (KEEPS negRisk), refetched by slug for full markets."""
    out: list[dict] = []
    seen: set[str] = set()
    for q in queries:
        try:
            data = BASE.http_get(f"{GAMMA}/public-search", {"q": q})
        except Exception as exc:  # noqa: BLE001
            print(f"{label} {q!r} failed: {exc}", flush=True)
            continue
        for event in data.get("events") or []:
            if not isinstance(event, dict):
                continue
            slug = str(event.get("slug") or "")
            if not slug or slug in seen:
                continue
            try:
                full = BASE.http_get(f"{GAMMA}/events", {"slug": slug})
                if isinstance(full, list) and full:
                    event = full[0]
            except Exception:  # noqa: BLE001
                pass
            if len(event.get("markets") or []) < 3:
                continue
            seen.add(slug)
            out.append(event)
        print(f"{label} {q!r} accumulated={len(out)}", flush=True)
    return out


# Sports leagues / phrasings that publish 1X2 (draw-bearing) match events.
C2_SEARCH_QUERIES = [
    "end in a draw",
    "will the match be a draw",
    "vs draw",
    "soccer draw",
    "premier league match",
    "la liga match",
    "serie a match",
    "bundesliga match",
    "ligue 1 match",
    "champions league match",
    "europa league match",
    "mls soccer",
    "world cup match",
    "cricket match draw",
    "test match draw",
    "dota 2 bo2 draw",
    "lol bo2 draw",
    "rugby draw",
    "nhl draw",
]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--output", default="data/stackables_catalog_c2.json")
    ap.add_argument("--max-events", type=int, default=6_000)
    ap.add_argument("--max-pages-open", type=int, default=120)
    ap.add_argument("--max-pages-closed", type=int, default=400)
    ap.add_argument("--no-keyset", action="store_true", help="search only (faster smoke)")
    args = ap.parse_args()

    events: dict[str, dict] = {}

    def add(batch: list[dict], label: str) -> None:
        before = len(events)
        for event in batch:
            slug = str(event.get("slug") or "")
            if slug and slug not in events:
                events[slug] = event
        print(f"{label}: +{len(events) - before} total={len(events)}", flush=True)

    if not args.no_keyset:
        add(
            page_events_any(
                closed=False, max_events=args.max_events, max_pages=args.max_pages_open
            ),
            "keyset_open",
        )
        add(
            page_events_any(
                closed=True, max_events=args.max_events, max_pages=args.max_pages_closed
            ),
            "keyset_closed",
        )
    add(search_events_any(C2_SEARCH_QUERIES, label="search"), "search")

    groups: list[dict] = []
    seen_gid: set[str] = set()
    events_with_groups: set[str] = set()
    for event in events.values():
        for g in groups_c2(event):
            gid = g["group_id"]
            if gid in seen_gid:
                continue
            seen_gid.add(gid)
            groups.append(g)
            events_with_groups.add(g["event_slug"])

    out = {
        "study": "stackables_floor_cover_c2",
        "kinds": ["C2_double_chance"],
        "event_count": len(events_with_groups),
        "group_count": len(groups),
        "per_kind_group_counts": {"C2_double_chance": len(groups)},
        "per_kind_event_counts": {"C2_double_chance": len(events_with_groups)},
        "events_scanned": len(events),
        "groups": groups,
        "notes": [
            "C2: NO(win A) + NO(win B) for a clean 1X2 event — floor $1, $2 on draw.",
            "1X = NO(win B) = Home-or-Draw; X2 = NO(win A) = Draw-or-Away.",
            "Only clean 3-way events (1 draw + 2 win Yes/No markets) are emitted.",
            "negRisk events are KEPT here (1X2 draw markets are negRisk only).",
            "legs [no_win_low, no_win_high]; reconstruction uses min of the two balances.",
        ],
    }
    path = Path(args.output)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(out) + "\n", encoding="utf-8")
    print(
        f"wrote {path} events_scanned={len(events)} "
        f"events_with_groups={len(events_with_groups)} groups={len(groups)} "
        f"bytes={path.stat().st_size}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
