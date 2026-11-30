#!/usr/bin/env python3
"""Bake B1 deadline-band stackable cover groups from Gamma.

B1 pairs two "will <claim> by <date>?" YES/NO markets on the *same* underlying
claim ladder (one non-NegRisk multi-market event whose rungs differ only by
deadline). For an early deadline L and a later deadline U (L < U):

  leg yes_by_late  = YES token of the later deadline (by U)
  leg no_by_early  = NO  token of the earlier deadline (by L)

Holding both together pays a $1 floor in every outcome and $2 when the event
happens in the window (L, U]:

  * happens by L (early): YES(by U)=$1, NO(by L)=$0                -> $1
  * happens in (L, U]    : YES(by U)=$1, NO(by L)=$1               -> $2
  * happens after U / never (late): YES(by U)=$0, NO(by L)=$1      -> $1

Legs are ordered [yes_by_late, no_by_early]; downstream reconstruction treats
this as the same two-asset min-balance check as A1/A2/A3 (roles no_by_early ->
low bound, yes_by_late -> high bound).

Output: data/stackables_catalog_b1.json with kind=B1_by_yes_no_by only.
"""

from __future__ import annotations

import argparse
import calendar
import importlib.util
import json
import re
import sys
from datetime import date, datetime
from pathlib import Path
from typing import Any


def _load_base():
    """Reuse http_get / yes_no_tokens / discovery from the sibling bake script."""
    path = Path(__file__).resolve().parent / "bake_stackables_catalog.py"
    spec = importlib.util.spec_from_file_location("bake_stackables_catalog", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


BASE = _load_base()

_MONTHS = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
    "jul": 7, "aug": 8, "sep": 9, "sept": 9, "oct": 10, "nov": 11, "dec": 12,
}
_MONTH_RE = (
    r"(jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|jul(?:y)?|"
    r"aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)"
)

# "... by November 30 2025?" / "... by December 31, 2026?" / "... by June 30?"
BY_MONTH_DAY_RE = re.compile(
    r"\bby\s+" + _MONTH_RE + r"\.?\s+([0-9]{1,2})(?:st|nd|rd|th)?"
    r"(?:\s*,?\s*([0-9]{4}))?",
    re.I,
)
# "... by December 2026?" (month + year, no day -> end of that month)
BY_MONTH_YEAR_RE = re.compile(
    r"\bby\s+" + _MONTH_RE + r"\.?\s*,?\s*([0-9]{4})\b",
    re.I,
)
# "... by 2027?" / "... by the end of 2026?"
BY_YEAR_RE = re.compile(r"\bby\s+(?:the\s+)?(?:end\s+of\s+)?([0-9]{4})\b", re.I)

# Title / slug signal that an event is a "by <deadline>" ladder.
BY_TITLE_RE = re.compile(r"\bby\b", re.I)


def _month_num(token: str) -> int | None:
    return _MONTHS.get(token[:4].lower()) or _MONTHS.get(token[:3].lower())


def _end_date_year(end_date_iso: str | None) -> int | None:
    if not end_date_iso:
        return None
    try:
        return datetime.fromisoformat(str(end_date_iso).replace("Z", "+00:00")).year
    except ValueError:
        return None


def parse_deadline(question: str, end_date_iso: str | None) -> date | None:
    """Parse a resolution deadline date from a "... by <date>?" question.

    Year, when absent from the question, is inferred from the market endDate
    (which trails the deadline by hours/days). Deadlines near a year boundary
    are corrected by preferring the year that lands the parsed month/day on or
    before the endDate.
    """
    text = question or ""

    m = BY_MONTH_DAY_RE.search(text)
    if m:
        mon = _month_num(m.group(1))
        if mon is None:
            return None
        try:
            day = int(m.group(2))
        except (TypeError, ValueError):
            return None
        year = int(m.group(3)) if m.group(3) else None
        if year is None:
            year = _infer_year(mon, day, end_date_iso)
        if year is None:
            return None
        return _safe_date(year, mon, day)

    m = BY_MONTH_YEAR_RE.search(text)
    if m:
        mon = _month_num(m.group(1))
        if mon is None:
            return None
        year = int(m.group(2))
        last = calendar.monthrange(year, mon)[1]
        return _safe_date(year, mon, last)

    m = BY_YEAR_RE.search(text)
    if m:
        year = int(m.group(1))
        return _safe_date(year, 12, 31)

    return None


def _infer_year(month: int, day: int, end_date_iso: str | None) -> int | None:
    base_year = _end_date_year(end_date_iso)
    if base_year is None:
        return None
    end_dt = None
    try:
        end_dt = datetime.fromisoformat(
            str(end_date_iso).replace("Z", "+00:00")
        ).date()
    except ValueError:
        end_dt = None
    # Deadline should fall on or slightly before the endDate. If placing it in
    # base_year lands well after endDate, the endDate has rolled into the next
    # year (e.g. "December 31" -> endDate 2027-01-01) so use base_year - 1.
    cand = _safe_date(base_year, month, day)
    if cand is not None and end_dt is not None and (cand - end_dt).days > 40:
        return base_year - 1
    return base_year


def _safe_date(year: int, month: int, day: int) -> date | None:
    try:
        return date(year, month, day)
    except ValueError:
        return None


def groups_b1(event: dict[str, Any]) -> list[dict[str, Any]]:
    """YES(by U) + NO(by L), L < U, within one same-claim deadline ladder."""
    slug = str(event.get("slug") or "")
    title = str(event.get("title") or slug)
    end_date = (
        event.get("endDate") or event.get("end_date") or event.get("endDateIso")
    )
    end_date = str(end_date) if end_date else None

    # rung: (deadline_date, yes_token, no_token, question)
    rungs: list[tuple[date, str, str, str]] = []
    for market in event.get("markets") or []:
        if not isinstance(market, dict):
            continue
        q = str(market.get("question") or "")
        deadline = parse_deadline(q, market.get("endDate"))
        if deadline is None:
            continue
        yes_t, no_t = BASE.yes_no_tokens(market)
        if not yes_t or not no_t:
            continue
        rungs.append((deadline, yes_t, no_t, q))

    # Dedup by deadline date (keep first seen) then order ascending.
    by_date: dict[date, tuple[date, str, str, str]] = {}
    for row in rungs:
        by_date.setdefault(row[0], row)
    ordered = sorted(by_date.values(), key=lambda r: r[0])
    if len(ordered) < 2:
        return []

    groups: list[dict[str, Any]] = []
    for i, (lo_d, _yes_lo, no_lo, q_lo) in enumerate(ordered):
        for hi_d, yes_hi, _no_hi, q_hi in ordered[i + 1:]:
            lo_iso = lo_d.isoformat()
            hi_iso = hi_d.isoformat()
            gid = f"{slug}|no_by:{lo_iso}|yes_by:{hi_iso}"
            groups.append(
                {
                    "group_id": gid,
                    "kind": "B1_by_yes_no_by",
                    "event_slug": slug,
                    "event_title": title,
                    "end_date": end_date,
                    # numeric ordinal thresholds keep the low<high contract that
                    # the study loader expects (L=early deadline, U=late deadline)
                    "low_threshold": float(lo_d.toordinal()),
                    "high_threshold": float(hi_d.toordinal()),
                    "legs": [
                        {
                            "role": "yes_by_late",
                            "asset": yes_hi,
                            "question": q_hi,
                            "deadline": hi_iso,
                        },
                        {
                            "role": "no_by_early",
                            "asset": no_lo,
                            "question": q_lo,
                            "deadline": lo_iso,
                        },
                    ],
                    "floor_units": 1,
                    "max_units": 2,
                }
            )
    return groups


B1_SEARCH_QUERIES = [
    "airdrop by",
    "nuclear test by",
    "ceasefire cancelled by",
    "recession by",
    "rate cut by",
    "by december 31",
    "by june 30",
    "by march 31",
    "by september 30",
    "by end of 2026",
    "by 2026",
    "by 2027",
    "launch by",
    "resign by",
    "ipo by",
    "by the end of",
    "war by",
    "shutdown by",
    "listed by",
    "mainnet by",
]


# Slugs that look like calendar-year / "out-in-YEAR" ladders rather than true
# "by <deadline>" bands. Prefer excluding these for cleaner B1 PMF signal.
NOISY_SLUG_RE = re.compile(
    r"(?:out-in-\d{4}|(?:^|-)in-20\d{2}$|before-20\d{2})",
    re.I,
)
STRICT_BY_SLUG_RE = re.compile(r"(?:^|-)by(?:-|$)", re.I)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--output", default="data/stackables_catalog_b1.json")
    ap.add_argument("--max-events", type=int, default=5_000)
    ap.add_argument("--max-pages-open", type=int, default=200)
    ap.add_argument("--max-pages-closed", type=int, default=400)
    ap.add_argument(
        "--strict-by-only",
        action="store_true",
        help="Keep only event slugs containing '-by-' / 'by-' and drop yearish noise.",
    )
    args = ap.parse_args()

    events: dict[str, dict] = {}

    def add(batch: list[dict], label: str) -> None:
        before = len(events)
        for event in batch:
            slug = str(event.get("slug") or "")
            if not slug or slug in events:
                continue
            if args.strict_by_only:
                if not STRICT_BY_SLUG_RE.search(slug) or NOISY_SLUG_RE.search(slug):
                    continue
            events[slug] = event
        print(f"{label}: +{len(events) - before} total={len(events)}", flush=True)

    add(
        BASE.page_events(
            closed=False,
            max_events=args.max_events,
            max_pages=args.max_pages_open,
            title_re=BY_TITLE_RE,
        ),
        "keyset_open_by",
    )
    add(
        BASE.page_events(
            closed=True,
            max_events=args.max_events,
            max_pages=args.max_pages_closed,
            title_re=BY_TITLE_RE,
        ),
        "keyset_closed_by",
    )
    add(
        BASE.search_events(B1_SEARCH_QUERIES, title_re=None, label="search_by"),
        "search_by",
    )

    groups: list[dict] = []
    seen_gid: set[str] = set()
    events_with_groups: set[str] = set()
    for event in events.values():
        for g in groups_b1(event):
            gid = g["group_id"]
            if gid in seen_gid:
                continue
            seen_gid.add(gid)
            groups.append(g)
            events_with_groups.add(g["event_slug"])

    out = {
        "study": "stackables_floor_cover_b1",
        "kinds": ["B1_by_yes_no_by"],
        "event_count": len(events_with_groups),
        "group_count": len(groups),
        "per_kind_group_counts": {"B1_by_yes_no_by": len(groups)},
        "per_kind_event_counts": {"B1_by_yes_no_by": len(events_with_groups)},
        "groups": groups,
        "notes": [
            "B1: YES(by U) + NO(by L), L<U — deadline band on one claim ladder.",
            "Floor $1 (never / early / late); $2 if event happens in (L, U].",
            "legs [yes_by_late, no_by_early]; reconstruction uses min of the two balances.",
            "Deadlines parsed from 'by <date>' questions; year inferred from endDate when absent.",
            (
                "strict-by-only: slug must contain by-token; drop out-in-YEAR / yearish noise."
                if args.strict_by_only
                else "full bake (includes yearish ladders — prefer strict-by ablation for PMF)."
            ),
        ],
        "strict_by_only": bool(args.strict_by_only),
    }
    path = Path(args.output)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(out) + "\n", encoding="utf-8")
    print(
        f"wrote {path} events_with_groups={len(events_with_groups)} "
        f"groups={len(groups)} bytes={path.stat().st_size}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
