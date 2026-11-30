#!/usr/bin/env python3
"""Bake floor-bearing cover-with-overlap stackable groups from Gamma.

Three kinds of two-leg cover groups are emitted (all non-NegRisk):

  A2  YES(above L) + NO(above U),      L < U   -> synthetic below/at-most U
  A1  YES(above L) + YES(below U),     L < U   -> explicit below/under leg
  A3  YES(over  N) + YES(under M),     N < M   -> sports / totals over-under

For every group both legs held together pay a $1 floor outside the band and
$2 inside (L, U] / [N, M) (bounds per market rules).  Each leg list is ordered
[low_leg, high_leg] so downstream reconstruction can treat any kind as the same
two-asset balance check (min of the two leg balances).

Output: data/stackables_catalog_v2.json with every kind and per-kind counts.
"""

from __future__ import annotations

import argparse
import json
import random
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

UA = "emmett-public-collect/bake-stackables/0.2"
GAMMA = "https://gamma-api.polymarket.com"

# --- A2: "above/over X" ladder rungs (existing behaviour) --------------------
ABOVE_RE = re.compile(
    r"(?:above|over|greater than|at least|≥|>)\s*\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)\s*(k|m|b|%|°c|°f|c|f)?",
    re.I,
)
# "Will the price of Bitcoin be above $56,000 on July 29?"
ABOVE_RE_ALT = re.compile(
    r"\b(?:above|over)\s+\$?([0-9][0-9,]*(?:\.[0-9]+)?)\b",
    re.I,
)

# --- Generic numeric extraction (first number w/ optional k/m/b suffix) ------
NUM_RE = re.compile(r"\$?\s*([0-9][0-9,]*(?:\.[0-9]+)?)\s*(k|m|b|bn)?", re.I)

# --- A1: price above (low) vs below/under/at-most (high) ---------------------
A1_LOW_RE = re.compile(
    r"\b(above|at least|greater than|more than|reach(?:es|ed)?|hits?|climbs?|rises?|>=|>)\b",
    re.I,
)
A1_HIGH_RE = re.compile(
    r"\b(below|under|at most|less than|fewer|<=|<|dips?|dipped|drops?|falls?|or\s+less|or\s+fewer)\b",
    re.I,
)

# --- A3: totals over (low) vs under (high) -----------------------------------
A3_LOW_RE = re.compile(r"\b(over|or\s+more|more than|at least)\b", re.I)
A3_HIGH_RE = re.compile(r"\b(under|or\s+fewer|or\s+less|fewer than|less than)\b", re.I)

# --- cross-event A1 signature helpers ----------------------------------------
UNDERLYING_ALIASES = {
    "bitcoin": "bitcoin",
    "btc": "bitcoin",
    "ethereum": "ethereum",
    "eth": "ethereum",
    "solana": "solana",
    "sol": "solana",
    "xrp": "xrp",
    "ripple": "xrp",
    "dogecoin": "dogecoin",
    "doge": "dogecoin",
    "bnb": "bnb",
    "binance coin": "bnb",
}
UNDERLYING_RE = re.compile(
    r"\b(bitcoin|btc|ethereum|eth|solana|sol|xrp|ripple|dogecoin|doge|bnb|binance coin)\b",
    re.I,
)
DATE_SIG_RE = re.compile(
    r"\b(jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|jun(?:e)?|jul(?:y)?|aug(?:ust)?|sep(?:tember)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)\.?\s*-?\s*([0-9]{1,2})\b",
    re.I,
)


def http_get(url: str, params: dict | None = None, timeout: float = 60.0) -> Any:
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


def _parse_num(raw: str, suffix: str | None) -> float | None:
    try:
        x = float(raw.replace(",", ""))
    except ValueError:
        return None
    suf = (suffix or "").lower()
    if suf == "k":
        x *= 1_000
    elif suf == "m":
        x *= 1_000_000
    elif suf in {"b", "bn"}:
        x *= 1_000_000_000
    return x


def first_number(text: str) -> float | None:
    m = NUM_RE.search(text or "")
    if not m:
        return None
    return _parse_num(m.group(1), m.group(2))


def threshold_from_question(question: str) -> float | None:
    text = question or ""
    m = ABOVE_RE.search(text) or ABOVE_RE_ALT.search(text)
    if not m:
        return None
    groups = m.groups()
    raw = groups[0]
    suf = groups[1] if len(groups) > 1 else None
    return _parse_num(raw, suf)


def yes_no_tokens(market: dict[str, Any]) -> tuple[str | None, str | None]:
    try:
        outcomes = market.get("outcomes")
        tokens = market.get("clobTokenIds")
        if isinstance(outcomes, str):
            outcomes = json.loads(outcomes)
        if isinstance(tokens, str):
            tokens = json.loads(tokens)
        if not outcomes or not tokens or len(outcomes) != len(tokens):
            return None, None
        yes_t = no_t = None
        for o, t in zip(outcomes, tokens):
            label = str(o).strip().lower()
            if label == "yes":
                yes_t = str(t)
            elif label == "no":
                no_t = str(t)
        return yes_t, no_t
    except Exception:
        return None, None


_SUBJECT_STRIP_RE = re.compile(
    r"(\$|[0-9][0-9,]*(?:\.[0-9]+)?|\b(?:k|m|b|bn|over|under|above|below|line|or more|or fewer|or less|at least|at most|more than|less than|fewer than|greater than)\b|[^a-z ])",
    re.I,
)


def subject_key(question: str) -> str:
    """Normalize a market question to its underlying subject by dropping the
    threshold number and over/under wording, so only same-underlying line
    markets (e.g. multiple total lines for one game) are paired together."""
    s = _SUBJECT_STRIP_RE.sub(" ", (question or "").lower())
    return re.sub(r"\s+", " ", s).strip()


def over_under_tokens(market: dict[str, Any]) -> tuple[str | None, str | None]:
    """Return (over_token, under_token) for a market with Over/Under outcomes."""
    try:
        outcomes = market.get("outcomes")
        tokens = market.get("clobTokenIds")
        if isinstance(outcomes, str):
            outcomes = json.loads(outcomes)
        if isinstance(tokens, str):
            tokens = json.loads(tokens)
        if not outcomes or not tokens or len(outcomes) != len(tokens):
            return None, None
        over_t = under_t = None
        for o, t in zip(outcomes, tokens):
            label = str(o).strip().lower()
            if label == "over":
                over_t = str(t)
            elif label == "under":
                under_t = str(t)
        return over_t, under_t
    except Exception:
        return None, None


def underlying_of(text: str) -> str | None:
    m = UNDERLYING_RE.search(text or "")
    if not m:
        return None
    return UNDERLYING_ALIASES.get(m.group(1).lower())


def date_sig_of(text: str) -> str | None:
    m = DATE_SIG_RE.search(text or "")
    if not m:
        m2 = re.search(r"\b(\d{4})-(\d{2})-(\d{2})\b", text or "")
        if m2:
            return f"{m2.group(2)}-{m2.group(3)}"
        return None
    return f"{m.group(1)[:3].lower()}-{int(m.group(2)):02d}"


# ---------------------------------------------------------------------------
# Discovery
# ---------------------------------------------------------------------------
def page_events(
    *,
    closed: bool,
    max_events: int,
    max_pages: int,
    title_re: re.Pattern[str] | None,
) -> list[dict]:
    out: list[dict] = []
    seen: set[str] = set()
    cursor: str | None = None
    pages = 0
    while len(out) < max_events and pages < max_pages:
        params: dict = {"limit": 100, "closed": str(closed).lower()}
        if cursor:
            params["after_cursor"] = cursor
        data = http_get(f"{GAMMA}/events/keyset", params)
        events = data.get("events") or []
        if not events:
            break
        for event in events:
            if not isinstance(event, dict):
                continue
            if event.get("negRisk"):
                continue
            slug = str(event.get("slug") or "")
            if not slug or slug in seen:
                continue
            title = f"{event.get('title') or ''} {slug}"
            markets = event.get("markets") or []
            if len(markets) < 2:
                continue
            if title_re is not None and not title_re.search(title):
                continue
            seen.add(slug)
            out.append(event)
            if len(out) >= max_events:
                break
        pages += 1
        if pages % 25 == 0:
            print(
                f"keyset closed={closed} pages={pages} candidates={len(out)}",
                flush=True,
            )
        nxt = data.get("next_cursor")
        if not nxt or nxt == cursor:
            break
        cursor = str(nxt)
    return out


def search_events(
    queries: list[str],
    *,
    title_re: re.Pattern[str] | None,
    min_markets: int = 2,
    label: str = "search",
) -> list[dict]:
    """Supplement keyset with public-search hits, refetched by slug for full markets."""
    out: list[dict] = []
    seen: set[str] = set()
    for q in queries:
        try:
            data = http_get(f"{GAMMA}/public-search", {"q": q})
        except Exception as exc:  # noqa: BLE001
            print(f"{label} {q!r} failed: {exc}", flush=True)
            continue
        for event in data.get("events") or []:
            if not isinstance(event, dict) or event.get("negRisk"):
                continue
            slug = str(event.get("slug") or "")
            if not slug or slug in seen:
                continue
            title = f"{event.get('title') or ''} {slug}"
            if title_re is not None and not title_re.search(title):
                continue
            # public-search often omits full markets — refetch by slug
            try:
                full = http_get(f"{GAMMA}/events", {"slug": slug})
                if isinstance(full, list) and full:
                    event = full[0]
            except Exception:  # noqa: BLE001
                pass
            markets = event.get("markets") or []
            if event.get("negRisk") or len(markets) < min_markets:
                continue
            seen.add(slug)
            out.append(event)
        print(f"{label} {q!r} accumulated={len(out)}", flush=True)
    return out


# ---------------------------------------------------------------------------
# Group builders
# ---------------------------------------------------------------------------
def _event_meta(event: dict[str, Any]) -> tuple[str, str, str | None]:
    slug = str(event.get("slug") or "")
    title = str(event.get("title") or slug)
    end_date = event.get("endDate") or event.get("end_date") or event.get("endDateIso")
    return slug, title, (str(end_date) if end_date else None)


def groups_a2(event: dict[str, Any]) -> list[dict[str, Any]]:
    slug, title, end_date = _event_meta(event)
    rungs: list[tuple[float, str, str, str]] = []  # threshold, yes, no, question
    for market in event.get("markets") or []:
        if not isinstance(market, dict):
            continue
        q = str(market.get("question") or "")
        thr = threshold_from_question(q)
        if thr is None:
            continue
        yes_t, no_t = yes_no_tokens(market)
        if not yes_t or not no_t:
            continue
        rungs.append((thr, yes_t, no_t, q))
    by_thr: dict[float, tuple[float, str, str, str]] = {}
    for row in rungs:
        by_thr.setdefault(row[0], row)
    ordered = sorted(by_thr.values(), key=lambda r: r[0])
    if len(ordered) < 2:
        return []
    groups: list[dict[str, Any]] = []
    for i, (lo, yes_lo, _no_lo, q_lo) in enumerate(ordered):
        for hi, _yes_hi, no_hi, q_hi in ordered[i + 1 :]:
            gid = f"{slug}|above:{lo:g}|no_above:{hi:g}"
            groups.append(
                {
                    "group_id": gid,
                    "kind": "A2_above_yes_no_above",
                    "event_slug": slug,
                    "event_title": title,
                    "end_date": end_date,
                    "low_threshold": lo,
                    "high_threshold": hi,
                    "legs": [
                        {"role": "yes_above_low", "asset": yes_lo, "question": q_lo, "threshold": lo},
                        {"role": "no_above_high", "asset": no_hi, "question": q_hi, "threshold": hi},
                    ],
                    "floor_units": 1,
                    "max_units": 2,
                }
            )
    return groups


def _directional_rungs(
    event: dict[str, Any], low_re: re.Pattern[str], high_re: re.Pattern[str]
) -> tuple[list[tuple[float, str, str]], list[tuple[float, str, str]]]:
    """Return (low_rungs, high_rungs) using YES tokens only; each rung=(thr, yes_asset, q)."""
    lows: list[tuple[float, str, str]] = []
    highs: list[tuple[float, str, str]] = []
    for market in event.get("markets") or []:
        if not isinstance(market, dict):
            continue
        q = str(market.get("question") or "")
        is_high = bool(high_re.search(q))
        is_low = bool(low_re.search(q))
        # A market that matches only one direction is a clean rung.
        if is_high == is_low:
            continue
        thr = first_number(q)
        if thr is None:
            continue
        yes_t, _no_t = yes_no_tokens(market)
        if not yes_t:
            continue
        (highs if is_high else lows).append((thr, yes_t, q))
    return lows, highs


def _dedup_by_thr(rungs: list[tuple[float, str, str]]) -> list[tuple[float, str, str]]:
    by_thr: dict[float, tuple[float, str, str]] = {}
    for row in rungs:
        by_thr.setdefault(row[0], row)
    return sorted(by_thr.values(), key=lambda r: r[0])


def groups_a1(event: dict[str, Any]) -> list[dict[str, Any]]:
    """Within-event YES(above L) + YES(below U), L < U."""
    slug, title, end_date = _event_meta(event)
    lows, highs = _directional_rungs(event, A1_LOW_RE, A1_HIGH_RE)
    lows = _dedup_by_thr(lows)
    highs = _dedup_by_thr(highs)
    if not lows or not highs:
        return []
    groups: list[dict[str, Any]] = []
    for lo, yes_lo, q_lo in lows:
        for hi, yes_hi, q_hi in highs:
            if lo >= hi:
                continue
            gid = f"{slug}|above:{lo:g}|below:{hi:g}"
            groups.append(
                {
                    "group_id": gid,
                    "kind": "A1_above_below",
                    "event_slug": slug,
                    "event_title": title,
                    "end_date": end_date,
                    "low_threshold": lo,
                    "high_threshold": hi,
                    "legs": [
                        {"role": "yes_above_low", "asset": yes_lo, "question": q_lo, "threshold": lo},
                        {"role": "yes_below_high", "asset": yes_hi, "question": q_hi, "threshold": hi},
                    ],
                    "floor_units": 1,
                    "max_units": 2,
                }
            )
    return groups


def groups_a1_cross(events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Pair YES(above L) from one event with YES(below U) from another when the
    (underlying, date) signature matches and L < U."""
    low_by_sig: dict[tuple[str, str], list[tuple[float, str, str, str, str, str | None]]] = {}
    high_by_sig: dict[tuple[str, str], list[tuple[float, str, str, str, str, str | None]]] = {}
    for event in events:
        slug, title, end_date = _event_meta(event)
        sig_text = f"{title} {slug}"
        u = underlying_of(sig_text)
        d = date_sig_of(sig_text)
        if not u or not d:
            continue
        sig = (u, d)
        lows, highs = _directional_rungs(event, A1_LOW_RE, A1_HIGH_RE)
        for thr, yes_t, q in _dedup_by_thr(lows):
            low_by_sig.setdefault(sig, []).append((thr, yes_t, q, slug, title, end_date))
        for thr, yes_t, q in _dedup_by_thr(highs):
            high_by_sig.setdefault(sig, []).append((thr, yes_t, q, slug, title, end_date))

    groups: list[dict[str, Any]] = []
    for sig in set(low_by_sig) & set(high_by_sig):
        for lo, yes_lo, q_lo, slug_lo, title_lo, end_lo in low_by_sig[sig]:
            for hi, yes_hi, q_hi, slug_hi, _title_hi, _end_hi in high_by_sig[sig]:
                if lo >= hi or slug_lo == slug_hi:
                    continue
                gid = f"{slug_lo}|above:{lo:g}||{slug_hi}|below:{hi:g}"
                groups.append(
                    {
                        "group_id": gid,
                        "kind": "A1_above_below",
                        "event_slug": slug_lo,
                        "event_title": f"{sig[0]} {sig[1]} (cross-event)",
                        "end_date": end_lo,
                        "low_threshold": lo,
                        "high_threshold": hi,
                        "legs": [
                            {"role": "yes_above_low", "asset": yes_lo, "question": q_lo, "threshold": lo},
                            {"role": "yes_below_high", "asset": yes_hi, "question": q_hi, "threshold": hi},
                        ],
                        "floor_units": 1,
                        "max_units": 2,
                    }
                )
    return groups


def _a3_group(slug, title, end_date, lo, hi, over_asset, under_asset, q_lo, q_hi, subj=""):
    tag = f"|s:{subj[:24]}" if subj else ""
    return {
        "group_id": f"{slug}{tag}|over:{lo:g}|under:{hi:g}",
        "kind": "A3_over_under",
        "event_slug": slug,
        "event_title": title,
        "end_date": end_date,
        "low_threshold": lo,
        "high_threshold": hi,
        "legs": [
            {"role": "yes_over_low", "asset": over_asset, "question": q_lo, "threshold": lo},
            {"role": "yes_under_high", "asset": under_asset, "question": q_hi, "threshold": hi},
        ],
        "floor_units": 1,
        "max_units": 2,
    }


def groups_a3(event: dict[str, Any]) -> list[dict[str, Any]]:
    """Over(N) + Under(M), N < M (sports / totals).

    Two market shapes are supported within one event:
      * Over/Under line markets ("Over vs Under Line: 215.5") — Over token of the
        low line paired with the Under token of the high line.
      * YES/NO "over N" / "under M" wording — YES token of each side.
    """
    slug, title, end_date = _event_meta(event)
    # Group Over/Under line markets by subject so only same-underlying lines
    # (e.g. several total lines for one game) pair — never across matchups.
    lines_by_subj: dict[str, list[tuple[float, str, str, str]]] = {}
    yn_over: list[tuple[float, str, str]] = []
    yn_under: list[tuple[float, str, str]] = []
    for market in event.get("markets") or []:
        if not isinstance(market, dict):
            continue
        q = str(market.get("question") or "")
        ov, un = over_under_tokens(market)
        if ov and un:
            ln = first_number(q)
            if ln is not None:
                lines_by_subj.setdefault(subject_key(q), []).append((ln, ov, un, q))
            continue
        is_high = bool(A3_HIGH_RE.search(q))
        is_low = bool(A3_LOW_RE.search(q))
        if is_high == is_low:
            continue
        thr = first_number(q)
        yes_t, _no_t = yes_no_tokens(market)
        if thr is None or not yes_t:
            continue
        (yn_under if is_high else yn_over).append((thr, yes_t, q))

    groups: list[dict[str, Any]] = []
    multi_subj = len(lines_by_subj) > 1
    for subj, subj_lines in lines_by_subj.items():
        by_line: dict[float, tuple[float, str, str, str]] = {}
        for row in subj_lines:
            by_line.setdefault(row[0], row)
        ordered = sorted(by_line.values(), key=lambda r: r[0])
        tag = subj if multi_subj else ""
        for i, (lo, ov_lo, _un_lo, q_lo) in enumerate(ordered):
            for hi, _ov_hi, un_hi, q_hi in ordered[i + 1 :]:
                groups.append(
                    _a3_group(slug, title, end_date, lo, hi, ov_lo, un_hi, q_lo, q_hi, subj=tag)
                )

    # YES/NO "over N" / "under M" wording paired within a shared subject.
    lows = _dedup_by_thr(yn_over)
    highs = _dedup_by_thr(yn_under)
    for lo, yes_lo, q_lo in lows:
        for hi, yes_hi, q_hi in highs:
            if lo < hi and subject_key(q_lo) == subject_key(q_hi):
                groups.append(_a3_group(slug, title, end_date, lo, hi, yes_lo, yes_hi, q_lo, q_hi))
    return groups


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
ABOVE_TITLE_RE = re.compile(r"\b(above|over)\b", re.I)
BELOW_TITLE_RE = re.compile(r"\b(below|under|at most|less than|dip|price|reach|hit)\b", re.I)

A2_SEARCH_QUERIES = [
    "bitcoin above",
    "ethereum above",
    "solana above",
    "xrp above",
    "doge above",
    "bnb above",
    "spo above",
    "fdv above",
    "fed above",
    "temperature above",
    "above on",
    "above $",
    "price above",
]
A1_SEARCH_QUERIES = [
    "bitcoin below",
    "ethereum below",
    "solana below",
    "xrp below",
    "doge below",
    "price below",
    "dip below",
    "under $",
    "at most",
    "less than",
    "what price will",
]
A3_SEARCH_QUERIES = [
    "total points over",
    "over under total",
    "over vs under line",
    "combine for points",
    "win totals over under",
    "strikeouts over",
    "goals over under",
    "runs over under",
    "point total ou",
    "game total ou",
    "over under",
]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--output", default="data/stackables_catalog_v2.json")
    ap.add_argument("--max-events", type=int, default=5_000)
    ap.add_argument("--max-pages-open", type=int, default=200)
    ap.add_argument("--max-pages-closed", type=int, default=800)
    ap.add_argument("--max-a3-per-event", type=int, default=200)
    args = ap.parse_args()

    # --- A2 / A1 price-ladder event universe -------------------------------
    price_events: dict[str, dict] = {}

    def add_price(batch: list[dict], label: str) -> None:
        before = len(price_events)
        for event in batch:
            slug = str(event.get("slug") or "")
            if slug and slug not in price_events:
                price_events[slug] = event
        print(f"{label}: +{len(price_events) - before} total={len(price_events)}", flush=True)

    add_price(
        page_events(
            closed=False,
            max_events=args.max_events,
            max_pages=args.max_pages_open,
            title_re=ABOVE_TITLE_RE,
        ),
        "keyset_open_above",
    )
    add_price(
        page_events(
            closed=True,
            max_events=args.max_events,
            max_pages=args.max_pages_closed,
            title_re=ABOVE_TITLE_RE,
        ),
        "keyset_closed_above",
    )
    add_price(
        search_events(A2_SEARCH_QUERIES, title_re=ABOVE_TITLE_RE, label="search_above"),
        "search_above",
    )
    # below / mixed events feed A1 (within-event + cross-event).
    add_price(
        search_events(A1_SEARCH_QUERIES, title_re=BELOW_TITLE_RE, label="search_below"),
        "search_below",
    )

    # --- A3 totals event universe ------------------------------------------
    # No title filter for totals: game-total events (e.g. "Celtics vs Heat")
    # carry the over/under markets without a totals keyword in the title.
    # groups_a3 self-filters events that lack over/under markets.
    totals_events: dict[str, dict] = {}
    for event in search_events(A3_SEARCH_QUERIES, title_re=None, label="search_totals"):
        slug = str(event.get("slug") or "")
        if slug and slug not in totals_events:
            totals_events[slug] = event
    print(f"totals_events total={len(totals_events)}", flush=True)

    # --- build groups ------------------------------------------------------
    groups: list[dict] = []
    seen_gid: set[str] = set()
    events_with_groups: set[str] = set()
    per_kind_events: dict[str, set[str]] = {}

    def emit(gs: list[dict]) -> None:
        for g in gs:
            gid = g["group_id"]
            if gid in seen_gid:
                continue
            seen_gid.add(gid)
            groups.append(g)
            events_with_groups.add(g["event_slug"])
            per_kind_events.setdefault(g["kind"], set()).add(g["event_slug"])

    for event in price_events.values():
        emit(groups_a2(event))
        emit(groups_a1(event))
    emit(groups_a1_cross(list(price_events.values())))
    for event in totals_events.values():
        gs = groups_a3(event)
        if len(gs) > args.max_a3_per_event:
            gs = gs[: args.max_a3_per_event]
        emit(gs)

    per_kind_counts: dict[str, int] = {}
    for g in groups:
        per_kind_counts[g["kind"]] = per_kind_counts.get(g["kind"], 0) + 1

    out = {
        "study": "stackables_floor_cover_v2",
        "kinds": sorted(per_kind_counts),
        "event_count": len(events_with_groups),
        "group_count": len(groups),
        "per_kind_group_counts": per_kind_counts,
        "per_kind_event_counts": {k: len(v) for k, v in per_kind_events.items()},
        "groups": groups,
        "notes": [
            "A2: YES(above L) + NO(above U), L<U — floor $1, $2 in band.",
            "A1: YES(above L) + YES(below U), L<U — explicit below/under high leg.",
            "A3: YES(over N) + YES(under M), N<M — sports / totals over-under.",
            "legs are ordered [low_leg, high_leg]; reconstruction uses min of the two balances.",
            "Pair-level groups; nested pairs can overlap in wallet capital sums.",
        ],
    }
    path = Path(args.output)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(out) + "\n", encoding="utf-8")
    print(
        f"wrote {path} events_with_groups={len(events_with_groups)} "
        f"groups={len(groups)} per_kind={per_kind_counts} bytes={path.stat().st_size}",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
