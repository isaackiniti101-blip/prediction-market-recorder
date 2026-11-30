#!/usr/bin/env python3
"""Local floor ablations from existing merges — no fleet, no API.

Reads NegRisk bag + stackables episode JSONL; writes JSON under --out-dir.
"""

from __future__ import annotations

import argparse
import json
import math
import re
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

WC_START = "2026-06-11"
WC_END = "2026-07-19"
FIF_DATE_RE = re.compile(r"fif-[a-z0-9]+-[a-z0-9]+-(\d{4}-\d{2}-\d{2})", re.I)


def month_of(ts: float | int | None) -> str | None:
    if ts is None:
        return None
    t = float(ts)
    if t > 1e12:
        t /= 1000.0
    if t <= 0:
        return None
    return datetime.fromtimestamp(t, tz=timezone.utc).strftime("%Y-%m")


def parse_event_end(ee: object) -> int | None:
    if ee is None or ee == "":
        return None
    if isinstance(ee, (int, float)):
        return int(ee)
    try:
        return int(datetime.fromisoformat(str(ee).replace("Z", "+00:00")).timestamp())
    except ValueError:
        return None


def effective_end_bags(e: dict, asof: int) -> int:
    """Match negrisk_temporal_study calendar: end_ts else asof (ignore event_end)."""
    if e.get("end_ts") is not None:
        return int(e["end_ts"])
    return asof


def effective_end_covers(e: dict, asof: int) -> int:
    """Stackables Clock B: min(end_ts, event_end) else asof."""
    cands: list[int] = []
    if e.get("end_ts") is not None:
        cands.append(int(e["end_ts"]))
    ee = parse_event_end(e.get("event_end"))
    if ee is not None:
        cands.append(ee)
    return min(cands) if cands else asof


def is_wc2026_episode(e: dict) -> bool:
    """Heuristic: World Cup 2026 tournament markets (not all FIFA friendlies)."""
    s = (e.get("event_slug") or "").lower()
    t = (e.get("event_title") or "").lower()
    if "world-cup" in s or "world cup" in t or "wc-2026" in s or "wc2026" in s:
        return True
    m = FIF_DATE_RE.search(s)
    if m and WC_START <= m.group(1) <= WC_END:
        return True
    return False


def week_end_ts(year: int, week: int) -> int:
    sunday = datetime.fromisocalendar(year, week, 7).replace(
        hour=23, minute=59, second=59, tzinfo=timezone.utc
    )
    return int(sunday.timestamp())


def iter_weeks(t0: int, t1: int) -> list[tuple[int, int]]:
    y0, w0, _ = datetime.fromtimestamp(t0, tz=timezone.utc).isocalendar()
    y1, w1, _ = datetime.fromtimestamp(t1, tz=timezone.utc).isocalendar()
    weeks: list[tuple[int, int]] = []
    y, w = y0, w0
    while (y, w) <= (y1, w1):
        weeks.append((y, w))
        w += 1
        max_w = datetime(y, 12, 28, tzinfo=timezone.utc).isocalendar()[1]
        if w > max_w:
            y += 1
            w = 1
    return weeks


def load_jsonl(path: Path) -> list[dict]:
    out: list[dict] = []
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                out.append(json.loads(line))
    return out


def collapse_max_form(eps: list[dict]) -> list[dict]:
    best: dict[tuple[str, str], dict] = {}
    for e in eps:
        key = (e["wallet"].lower(), e["event_slug"])
        fq = float(e.get("form_q") or 0)
        pq = float(e.get("peak_q") or 0)
        prev = best.get(key)
        if prev is None:
            best[key] = e
            continue
        pf, pp = float(prev.get("form_q") or 0), float(prev.get("peak_q") or 0)
        if fq > pf or (fq == pf and pq > pp):
            best[key] = e
    return list(best.values())


def gini(values: list[float]) -> float | None:
    xs = sorted(v for v in values if v > 0)
    if not xs:
        return None
    n = len(xs)
    tot = sum(xs)
    if tot <= 0:
        return None
    cum = sum((i + 1) * v for i, v in enumerate(xs))
    return float((2 * cum) / (n * tot) - (n + 1) / n)


def theme_of(slug: str, title: str) -> str:
    s = f"{slug} {title}".lower()
    if any(x in s for x in ("bitcoin", "btc", "eth-", "ethereum", "sol-", "crypto")):
        return "crypto_price"
    if any(x in s for x in ("fdv", "market-cap", "market cap", "valuation", "launch")):
        return "fdv_launch"
    if any(
        x in s
        for x in (
            "iran",
            "israel",
            "ukraine",
            "russia",
            "trump",
            "china",
            "taiwan",
            "nato",
            "venezuela",
            "nuclear",
            "ceasefire",
            "election",
            "president",
        )
    ):
        return "geopolitics_politics"
    if s.startswith("fif-") or "world-cup" in s or "world cup" in s:
        return "fifa_wc"
    if any(x in s for x in ("nba", "mlb", "nfl", "nhl", "ufc", "mls", "soccer", "epl", "atp")):
        return "sports_other"
    if any(x in s for x in ("fed", "rate", "cpi", "fomc", "inflation")):
        return "macro"
    return "other"


def calendar_series(
    episodes: list[dict],
    *,
    asof: int,
    q_field: str,
    min_q: float = 0.0,
    predicate=None,
    end_mode: str = "bags",
) -> list[dict]:
    forms = [int(e["form_ts"]) for e in episodes if e.get("form_ts")]
    if not forms:
        return []
    weeks = iter_weeks(min(forms), asof)
    end_fn = effective_end_bags if end_mode == "bags" else effective_end_covers
    # Precompute ends
    prepared = []
    for e in episodes:
        form = int(e.get("form_ts") or 0)
        if form <= 0:
            continue
        if predicate is not None and not predicate(e):
            continue
        q = float(e.get(q_field) or 0)
        if q < min_q:
            continue
        prepared.append((form, end_fn(e, asof), q, e["wallet"].lower()))

    rows = []
    for y, w in weeks:
        te = min(week_end_ts(y, w), asof)
        held = 0.0
        n = 0
        wallets: set[str] = set()
        for form, end_i, q, wallet in prepared:
            if form <= te < end_i:
                held += q
                n += 1
                wallets.add(wallet)
        rows.append(
            {
                "year_week": f"{y}-W{w:02d}",
                "date": datetime.fromtimestamp(te, tz=timezone.utc).strftime("%Y-%m-%d"),
                "week_end_ts": te,
                "open_sets": n,
                "capital_held": held,
                "wallets": len(wallets),
            }
        )
    return rows


def month_end_from_weeks(rows: list[dict]) -> dict[str, dict]:
    by_m: dict[str, dict] = {}
    for r in rows:
        m = r["date"][:7]
        by_m[m] = r
    return by_m


def write_json(path: Path, obj: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2) + "\n", encoding="utf-8")


def bags_calendar_and_wc(bags: list[dict], asof: int, out_dir: Path) -> dict:
    fields = ["form_q", "last_q", "peak_q"]
    series = {f: calendar_series(bags, asof=asof, q_field=f, end_mode="bags") for f in fields}
    wc = [e for e in bags if is_wc2026_episode(e)]
    non = [e for e in bags if not is_wc2026_episode(e)]
    wc_series = {
        "form_q": calendar_series(wc, asof=asof, q_field="form_q", end_mode="bags"),
        "peak_q": calendar_series(wc, asof=asof, q_field="peak_q", end_mode="bags"),
    }
    non_series = {
        "form_q": calendar_series(non, asof=asof, q_field="form_q", end_mode="bags"),
        "peak_q": calendar_series(non, asof=asof, q_field="peak_q", end_mode="bags"),
    }

    def peak_row(rows: list[dict]) -> dict | None:
        return max(rows, key=lambda r: r["capital_held"]) if rows else None

    # Anchors around WC
    anchors = ["2026-03-26", "2026-06-11", "2026-06-25", "2026-07-19", "2026-07-23"]

    def at_date(rows: list[dict], d: str) -> dict | None:
        for r in rows:
            if r["date"] == d:
                return r
        # nearest prior
        prior = [r for r in rows if r["date"] <= d]
        return prior[-1] if prior else None

    anchor_table = []
    for d in anchors:
        row = {
            "date": d,
            "bags_form": (at_date(series["form_q"], d) or {}).get("capital_held"),
            "bags_peak": (at_date(series["peak_q"], d) or {}).get("capital_held"),
            "bags_last": (at_date(series["last_q"], d) or {}).get("capital_held"),
            "wc_form": (at_date(wc_series["form_q"], d) or {}).get("capital_held"),
            "wc_peak": (at_date(wc_series["peak_q"], d) or {}).get("capital_held"),
            "non_wc_form": (at_date(non_series["form_q"], d) or {}).get("capital_held"),
            "non_wc_peak": (at_date(non_series["peak_q"], d) or {}).get("capital_held"),
        }
        anchor_table.append(row)

    out = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "asof_ts": asof,
        "note": (
            "Concurrent CapitalHeld(t) attributing each open bag at form_q / "
            "last_q / peak_q. Open window = form_ts..end_ts (else asof) — same as "
            "negrisk_temporal_study (does NOT clip on event_end). peak upper-bounds, "
            "form lower-bounds scale-in. WC = slug/title heuristic for 2026 tournament."
        ),
        "n_bags": len(bags),
        "n_wc_heuristic": len(wc),
        "n_non_wc": len(non),
        "peaks": {f: peak_row(series[f]) for f in fields},
        "wc_peaks": {k: peak_row(v) for k, v in wc_series.items()},
        "non_wc_peaks": {k: peak_row(v) for k, v in non_series.items()},
        "anchors": anchor_table,
        "month_end": {
            f: {
                m: {"date": r["date"], "capital_held": r["capital_held"], "open_sets": r["open_sets"]}
                for m, r in month_end_from_weeks(series[f]).items()
                if m >= "2025-01"
            }
            for f in fields
        },
        "wc_month_end_peak": {
            m: {"date": r["date"], "capital_held": r["capital_held"], "open_sets": r["open_sets"]}
            for m, r in month_end_from_weeks(wc_series["peak_q"]).items()
            if m >= "2025-01"
        },
        "non_wc_month_end_peak": {
            m: {"date": r["date"], "capital_held": r["capital_held"], "open_sets": r["open_sets"]}
            for m, r in month_end_from_weeks(non_series["peak_q"]).items()
            if m >= "2025-01"
        },
        "weekly": {
            "form_q": series["form_q"],
            "last_q": series["last_q"],
            "peak_q": series["peak_q"],
            "wc_peak_q": wc_series["peak_q"],
            "non_wc_peak_q": non_series["peak_q"],
            "wc_form_q": wc_series["form_q"],
            "non_wc_form_q": non_series["form_q"],
        },
    }
    write_json(out_dir / "floor-ablations-bags-calendar.json", out)
    write_json(
        out_dir / "floor-ablations-wc-split.json",
        {
            "generated_at": out["generated_at"],
            "heuristic": {
                "world_cup_title_or_slug": True,
                "fif_slug_date_in": [WC_START, WC_END],
            },
            "n_wc": len(wc),
            "n_non_wc": len(non),
            "anchors": anchor_table,
            "peaks": {
                "all_peak": out["peaks"]["peak_q"],
                "all_form": out["peaks"]["form_q"],
                "wc_peak": out["wc_peaks"]["peak_q"],
                "wc_form": out["wc_peaks"]["form_q"],
                "non_wc_peak": out["non_wc_peaks"]["peak_q"],
                "non_wc_form": out["non_wc_peaks"]["form_q"],
            },
        },
    )
    return out


def covers_and_combined(
    bags: list[dict],
    covers_by_fam: dict[str, list[dict]],
    asof: int,
    out_dir: Path,
) -> dict:
    collapsed = {fam: collapse_max_form(eps) for fam, eps in covers_by_fam.items()}
    # Combined unique WE across families
    combined_best: dict[tuple[str, str], dict] = {}
    for fam, eps in collapsed.items():
        for e in eps:
            key = (e["wallet"].lower(), e["event_slug"])
            fq = float(e.get("form_q") or 0)
            prev = combined_best.get(key)
            if prev is None or fq > float(prev.get("form_q") or 0):
                row = dict(e)
                row["_family"] = fam
                combined_best[key] = row
    combined = list(combined_best.values())

    cover_form = calendar_series(combined, asof=asof, q_field="form_q", end_mode="covers")
    cover_peak = calendar_series(combined, asof=asof, q_field="peak_q", end_mode="covers")
    # Bags-style open window for covers (end_ts/asof) — comparable to bags $75M series
    cover_form_bags_rule = calendar_series(
        combined, asof=asof, q_field="form_q", end_mode="bags"
    )
    cover_peak_bags_rule = calendar_series(
        combined, asof=asof, q_field="peak_q", end_mode="bags"
    )
    bags_form = calendar_series(bags, asof=asof, q_field="form_q", end_mode="bags")
    bags_peak = calendar_series(bags, asof=asof, q_field="peak_q", end_mode="bags")

    # Align by year_week
    def by_week(rows: list[dict]) -> dict[str, dict]:
        return {r["year_week"]: r for r in rows}

    bf, bp = by_week(bags_form), by_week(bags_peak)
    cf, cp = by_week(cover_form), by_week(cover_peak)
    cfb, cpb = by_week(cover_form_bags_rule), by_week(cover_peak_bags_rule)
    weeks = sorted(set(bf) | set(cf) | set(cfb))
    combined_rows = []
    for yw in weeks:
        bfr = bf.get(yw, {})
        bpr = bp.get(yw, {})
        cfr = cf.get(yw, {})
        cpr = cp.get(yw, {})
        cfbr = cfb.get(yw, {})
        cpbr = cpb.get(yw, {})
        date = bfr.get("date") or cfr.get("date") or cfbr.get("date")
        combined_rows.append(
            {
                "year_week": yw,
                "date": date,
                "bags_form": bfr.get("capital_held", 0.0),
                "bags_peak": bpr.get("capital_held", 0.0),
                "covers_form_event_end": cfr.get("capital_held", 0.0),
                "covers_peak_event_end": cpr.get("capital_held", 0.0),
                "covers_form_bags_rule": cfbr.get("capital_held", 0.0),
                "covers_peak_bags_rule": cpbr.get("capital_held", 0.0),
                "sum_form_event_end": float(bfr.get("capital_held", 0.0))
                + float(cfr.get("capital_held", 0.0)),
                "sum_peak_event_end": float(bpr.get("capital_held", 0.0))
                + float(cpr.get("capital_held", 0.0)),
                "sum_form_bags_rule": float(bfr.get("capital_held", 0.0))
                + float(cfbr.get("capital_held", 0.0)),
                "sum_peak_bags_rule": float(bpr.get("capital_held", 0.0))
                + float(cpbr.get("capital_held", 0.0)),
            }
        )

    # Size tiers on bags peak/form
    tiers = {}
    for min_q, label in [(100.0, "q_ge_100"), (1000.0, "q_ge_1000")]:
        tiers[label] = {
            "bags_form": calendar_series(
                bags, asof=asof, q_field="form_q", min_q=min_q, end_mode="bags"
            ),
            "bags_peak": calendar_series(
                bags, asof=asof, q_field="peak_q", min_q=min_q, end_mode="bags"
            ),
            "covers_form_bags_rule": calendar_series(
                combined, asof=asof, q_field="form_q", min_q=min_q, end_mode="bags"
            ),
            "covers_peak_bags_rule": calendar_series(
                combined, asof=asof, q_field="peak_q", min_q=min_q, end_mode="bags"
            ),
        }

    def peak_of(rows: list[dict], key: str) -> dict | None:
        return max(rows, key=lambda r: r[key]) if rows else None

    out = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "asof_ts": asof,
        "note": (
            "Covers = collapsed (wallet,event) across A2∪B1∪C2. "
            "covers_*_event_end clips on min(end_ts,event_end); "
            "covers_*_bags_rule matches bags open window (end_ts else asof). "
            "sum_*_bags_rule is the apples-to-apples concurrent floor stock."
        ),
        "cover_collapsed_sets": {fam: len(eps) for fam, eps in collapsed.items()},
        "cover_combined_sets": len(combined),
        "peaks": {
            "covers_form_event_end": peak_of(cover_form, "capital_held"),
            "covers_peak_event_end": peak_of(cover_peak, "capital_held"),
            "covers_form_bags_rule": peak_of(cover_form_bags_rule, "capital_held"),
            "covers_peak_bags_rule": peak_of(cover_peak_bags_rule, "capital_held"),
            "sum_form_bags_rule": peak_of(combined_rows, "sum_form_bags_rule"),
            "sum_peak_bags_rule": peak_of(combined_rows, "sum_peak_bags_rule"),
        },
        "month_end_combined": {
            r["date"][:7]: r
            for r in combined_rows
            if r.get("date") and r["date"][:7] >= "2025-01"
        },
        "weekly_combined": combined_rows,
        "by_family_cover_form_peaks": {
            fam: max(
                calendar_series(eps, asof=asof, q_field="form_q", end_mode="covers"),
                key=lambda r: r["capital_held"],
                default=None,
            )
            for fam, eps in collapsed.items()
        },
    }
    write_json(out_dir / "floor-ablations-combined-calendar.json", out)
    write_json(
        out_dir / "floor-ablations-size-tiers.json",
        {
            "generated_at": out["generated_at"],
            "tiers": {
                label: {
                    "peaks": {
                        k: (max(v, key=lambda r: r["capital_held"]) if v else None)
                        for k, v in series.items()
                    },
                    "month_end": {
                        k: {
                            m: {"date": r["date"], "capital_held": r["capital_held"]}
                            for m, r in month_end_from_weeks(v).items()
                            if m >= "2025-01"
                        }
                        for k, v in series.items()
                    },
                }
                for label, series in tiers.items()
            },
        },
    )
    return out


def duration_ablations(
    bags: list[dict],
    covers_by_fam: dict[str, list[dict]],
    asof: int,
    out_dir: Path,
) -> dict:
    def hold_days(e: dict) -> float | None:
        form = int(e.get("form_ts") or 0)
        if form <= 0:
            return None
        if e.get("end_ts") is not None:
            end = int(e["end_ts"])
        else:
            end = asof
        return max(0.0, (end - form) / 86400.0)

    def form_to_peak_unknown(e: dict) -> None:
        # Episodes only store peak_q magnitude, not peak timestamp — N/A
        return None

    def runway_days(e: dict) -> float | None:
        form = int(e.get("form_ts") or 0)
        ee = parse_event_end(e.get("event_end"))
        if form <= 0 or ee is None or ee <= form:
            return None
        return (ee - form) / 86400.0

    def exit_mix(eps: list[dict]) -> dict:
        counts: dict[str, int] = defaultdict(int)
        form_q: dict[str, float] = defaultdict(float)
        for e in eps:
            reason = e.get("end_reason") or ("censored" if e.get("censored") else "unknown")
            counts[str(reason)] += 1
            form_q[str(reason)] += float(e.get("form_q") or 0)
        return {
            "n": dict(counts),
            "form_q": dict(form_q),
            "n_total": len(eps),
            "form_q_total": sum(form_q.values()),
        }

    def quantiles(xs: list[float]) -> dict | None:
        if not xs:
            return None
        xs = sorted(xs)
        def q(p: float) -> float:
            i = min(len(xs) - 1, max(0, int(round(p * (len(xs) - 1)))))
            return xs[i]
        return {
            "n": len(xs),
            "p50": q(0.5),
            "p90": q(0.9),
            "mean": sum(xs) / len(xs),
        }

    bags_collapsed_note = "bags episodes are 1:1 wallet-event bags"
    covers = {fam: collapse_max_form(eps) for fam, eps in covers_by_fam.items()}

    # Formation-month still open at asof (covers combined + bags)
    def still_open_by_form_month(eps: list[dict], *, end_mode: str) -> dict[str, dict]:
        end_fn = effective_end_bags if end_mode == "bags" else effective_end_covers
        by: dict[str, dict] = defaultdict(
            lambda: {"formed_n": 0, "formed_form_q": 0.0, "open_n": 0, "open_form_q": 0.0}
        )
        for e in eps:
            m = month_of(e.get("form_ts"))
            if not m:
                continue
            fq = float(e.get("form_q") or 0)
            by[m]["formed_n"] += 1
            by[m]["formed_form_q"] += fq
            form = int(e.get("form_ts") or 0)
            if form <= asof < end_fn(e, asof):
                by[m]["open_n"] += 1
                by[m]["open_form_q"] += fq
        out = {}
        for m, v in sorted(by.items()):
            out[m] = {
                **v,
                "open_share_n": (v["open_n"] / v["formed_n"]) if v["formed_n"] else None,
                "open_share_form_q": (v["open_form_q"] / v["formed_form_q"])
                if v["formed_form_q"]
                else None,
            }
        return out

    combined_covers = []
    seen: set[tuple[str, str]] = set()
    for fam, eps in covers.items():
        for e in eps:
            key = (e["wallet"].lower(), e["event_slug"])
            if key in seen:
                continue
            # prefer already collapsed per fam; for combined dedupe keep first max form across
            seen.add(key)
            combined_covers.append(e)
    # Better: re-collapse across fams
    combined_covers = collapse_max_form(
        [e for eps in covers_by_fam.values() for e in eps]
    )

    # Hold by size bucket
    def hold_by_size(eps: list[dict]) -> dict:
        buckets = {"lt_100": [], "100_999": [], "ge_1000": []}
        for e in eps:
            if e.get("censored"):
                continue  # uncensored only for hold length
            hd = hold_days(e)
            if hd is None:
                continue
            q = float(e.get("form_q") or 0)
            if q < 100:
                buckets["lt_100"].append(hd)
            elif q < 1000:
                buckets["100_999"].append(hd)
            else:
                buckets["ge_1000"].append(hd)
        return {k: quantiles(v) for k, v in buckets.items()}

    # peak/form ratio as scale-in proxy (no peak timestamp in schema)
    def scale_in(eps: list[dict]) -> dict:
        ratios = []
        for e in eps:
            fq = float(e.get("form_q") or 0)
            pq = float(e.get("peak_q") or 0)
            if fq > 0:
                ratios.append(pq / fq)
        return {
            "note": "peak_q/form_q ratio; peak timestamp not in episode schema",
            "ratio_quantiles": quantiles(ratios),
            "share_scaled_gt_1_1": (sum(1 for r in ratios if r > 1.1) / len(ratios)) if ratios else None,
            "share_scaled_gt_2": (sum(1 for r in ratios if r > 2) / len(ratios)) if ratios else None,
        }

    out = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "asof_ts": asof,
        "bags": {
            "exit_mix": exit_mix(bags),
            "hold_uncensored_by_size": hold_by_size(bags),
            "runway_days_at_form": quantiles(
                [d for e in bags if (d := runway_days(e)) is not None]
            ),
            "scale_in": scale_in(bags),
            "cohort_still_open": {
                m: v
                for m, v in still_open_by_form_month(bags, end_mode="bags").items()
                if m >= "2025-01"
            },
        },
        "covers": {
            fam: {
                "exit_mix": exit_mix(eps),
                "hold_uncensored_by_size": hold_by_size(eps),
                "runway_days_at_form": quantiles(
                    [d for e in eps if (d := runway_days(e)) is not None]
                ),
                "scale_in": scale_in(eps),
                "cohort_still_open": {
                    m: v
                    for m, v in still_open_by_form_month(eps, end_mode="covers").items()
                    if m >= "2025-01"
                },
            }
            for fam, eps in covers.items()
        },
        "covers_combined": {
            "cohort_still_open": {
                m: v
                for m, v in still_open_by_form_month(combined_covers, end_mode="covers").items()
                if m >= "2025-01"
            },
            "cohort_still_open_bags_rule": {
                m: v
                for m, v in still_open_by_form_month(combined_covers, end_mode="bags").items()
                if m >= "2025-01"
            },
            "scale_in": scale_in(combined_covers),
            "exit_mix": exit_mix(combined_covers),
        },
        "note_form_to_peak": "Episode schema has no peak_ts; use peak/form ratio as scale-in proxy.",
    }
    write_json(out_dir / "floor-ablations-duration.json", out)
    return out


def who_ablations(
    bags: list[dict],
    covers_by_fam: dict[str, list[dict]],
    strict_b1_groups: set[str] | None,
    asof: int,
    out_dir: Path,
) -> dict:
    bags_w: dict[str, float] = defaultdict(float)
    for e in bags:
        bags_w[e["wallet"].lower()] += float(e.get("form_q") or 0)

    covers_coll = {fam: collapse_max_form(eps) for fam, eps in covers_by_fam.items()}
    covers_w: dict[str, float] = defaultdict(float)
    cover_we: dict[tuple[str, str], float] = {}
    for fam, eps in covers_coll.items():
        for e in eps:
            w = e["wallet"].lower()
            fq = float(e.get("form_q") or 0)
            covers_w[w] += fq
            key = (w, e["event_slug"])
            cover_we[key] = max(cover_we.get(key, 0.0), fq)

    bags_set, covers_set = set(bags_w), set(covers_w)
    both = bags_set & covers_set
    only_bags = bags_set - covers_set
    only_covers = covers_set - bags_set

    both_bags_q = sum(bags_w[w] for w in both)
    both_covers_q = sum(covers_w[w] for w in both)

    # Event HHI on collapsed cover form_q and bags form_q
    def hhi(weights: list[float]) -> float | None:
        tot = sum(weights)
        if tot <= 0:
            return None
        return sum((w / tot) ** 2 for w in weights)

    bag_by_event: dict[str, float] = defaultdict(float)
    for e in bags:
        bag_by_event[e["event_slug"]] += float(e.get("form_q") or 0)
    cover_by_event: dict[str, float] = defaultdict(float)
    for (w, ev), q in cover_we.items():
        cover_by_event[ev] += q

    # Monthly formation HHI (bags)
    bag_month_event: dict[str, dict[str, float]] = defaultdict(lambda: defaultdict(float))
    for e in bags:
        m = month_of(e.get("form_ts"))
        if not m or m < "2025-01":
            continue
        bag_month_event[m][e["event_slug"]] += float(e.get("form_q") or 0)
    hhi_monthly = {
        m: hhi(list(ev.values())) for m, ev in sorted(bag_month_event.items())
    }

    # Strict B1 monthly if group filter available
    strict_monthly = None
    if strict_b1_groups is not None:
        b1 = covers_by_fam.get("B1", [])
        strict_eps = [e for e in b1 if str(e.get("group_id")) in strict_b1_groups]
        strict_coll = collapse_max_form(strict_eps)
        monthly: dict[str, dict] = defaultdict(lambda: {"n": 0, "form_q": 0.0, "peak_q": 0.0})
        for e in strict_coll:
            m = month_of(e.get("form_ts"))
            if not m:
                continue
            monthly[m]["n"] += 1
            monthly[m]["form_q"] += float(e.get("form_q") or 0)
            monthly[m]["peak_q"] += float(e.get("peak_q") or 0)
        strict_cal = calendar_series(strict_coll, asof=asof, q_field="form_q", end_mode="covers")
        strict_cal_bags = calendar_series(
            strict_coll, asof=asof, q_field="form_q", end_mode="bags"
        )
        strict_monthly = {
            "collapsed_sets": len(strict_coll),
            "form_q": sum(float(e.get("form_q") or 0) for e in strict_coll),
            "peak_q": sum(float(e.get("peak_q") or 0) for e in strict_coll),
            "monthly_formation": {m: v for m, v in sorted(monthly.items()) if m >= "2025-01"},
            "calendar_peak_event_end": max(strict_cal, key=lambda r: r["capital_held"])
            if strict_cal
            else None,
            "calendar_peak_bags_rule": max(strict_cal_bags, key=lambda r: r["capital_held"])
            if strict_cal_bags
            else None,
            "month_end_held_event_end": {
                m: {"date": r["date"], "capital_held": r["capital_held"]}
                for m, r in month_end_from_weeks(strict_cal).items()
                if m >= "2025-01"
            },
            "month_end_held_bags_rule": {
                m: {"date": r["date"], "capital_held": r["capital_held"]}
                for m, r in month_end_from_weeks(strict_cal_bags).items()
                if m >= "2025-01"
            },
        }

    def top_share(totals: dict[str, float], ns=(10, 100)) -> dict:
        xs = sorted(totals.values(), reverse=True)
        tot = sum(xs) or 1.0
        return {
            f"top_{n}": sum(xs[:n]) / tot for n in ns if xs
        } | {"gini": gini(xs), "n_wallets": len(xs), "form_q": sum(xs)}

    # Lifetime wallet book
    all_w = bags_set | covers_set
    lifetime = []
    for w in all_w:
        lifetime.append(
            {
                "wallet": w,
                "bags_form_q": bags_w.get(w, 0.0),
                "covers_form_q": covers_w.get(w, 0.0),
                "total": bags_w.get(w, 0.0) + covers_w.get(w, 0.0),
            }
        )
    lifetime.sort(key=lambda r: -r["total"])

    out = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "wallet_overlap": {
            "n_bags_wallets": len(bags_set),
            "n_covers_wallets": len(covers_set),
            "n_both": len(both),
            "n_only_bags": len(only_bags),
            "n_only_covers": len(only_covers),
            "both_share_of_bags_wallets": len(both) / len(bags_set) if bags_set else None,
            "both_share_of_covers_wallets": len(both) / len(covers_set) if covers_set else None,
            "both_bags_form_q": both_bags_q,
            "both_covers_form_q": both_covers_q,
            "both_bags_form_q_share": both_bags_q / sum(bags_w.values()) if bags_w else None,
            "both_covers_form_q_share": both_covers_q / sum(covers_w.values()) if covers_w else None,
        },
        "concentration": {
            "bags": top_share(bags_w),
            "covers": top_share(covers_w),
            "combined_wallet_book": top_share(
                {w: bags_w.get(w, 0.0) + covers_w.get(w, 0.0) for w in all_w}
            ),
        },
        "event_hhi": {
            "bags_lifetime": hhi(list(bag_by_event.values())),
            "covers_lifetime": hhi(list(cover_by_event.values())),
            "bags_monthly_formation": hhi_monthly,
            "bags_top10_events": sorted(
                ({"event": k, "form_q": v} for k, v in bag_by_event.items()),
                key=lambda r: -r["form_q"],
            )[:10],
            "covers_top10_events": sorted(
                ({"event": k, "form_q": v} for k, v in cover_by_event.items()),
                key=lambda r: -r["form_q"],
            )[:10],
        },
        "strict_b1": strict_monthly,
        "top_wallets_sample": lifetime[:25],
    }
    write_json(out_dir / "floor-ablations-who.json", out)
    return out


def product_ablations(
    covers_by_fam: dict[str, list[dict]],
    out_dir: Path,
) -> dict:
    """$2 upside notional by month + theme time series (collapsed)."""
    by_fam_month: dict[str, dict[str, dict]] = {}
    theme_month: dict[str, dict[str, dict]] = defaultdict(
        lambda: defaultdict(lambda: {"n": 0, "form_q": 0.0, "peak_q": 0.0, "upside_q": 0.0})
    )

    for fam, eps in covers_by_fam.items():
        coll = collapse_max_form(eps)
        monthly: dict[str, dict] = defaultdict(
            lambda: {"n": 0, "form_q": 0.0, "peak_q": 0.0, "upside_q": 0.0}
        )
        for e in coll:
            m = month_of(e.get("form_ts"))
            if not m:
                continue
            fq = float(e.get("form_q") or 0)
            pq = float(e.get("peak_q") or 0)
            # Upside if in-band: extra $1 * q (= form_q floor units); max payout 2q
            upside = fq  # $2 band capital beyond floor
            monthly[m]["n"] += 1
            monthly[m]["form_q"] += fq
            monthly[m]["peak_q"] += pq
            monthly[m]["upside_q"] += upside
            th = theme_of(e.get("event_slug") or "", e.get("event_title") or "")
            theme_month[th][m]["n"] += 1
            theme_month[th][m]["form_q"] += fq
            theme_month[th][m]["peak_q"] += pq
            theme_month[th][m]["upside_q"] += upside
        by_fam_month[fam] = {m: v for m, v in sorted(monthly.items()) if m >= "2025-01"}

    # Combined collapse across families for theme/upside
    combined = collapse_max_form([e for eps in covers_by_fam.values() for e in eps])
    comb_month: dict[str, dict] = defaultdict(
        lambda: {"n": 0, "form_q": 0.0, "peak_q": 0.0, "upside_q": 0.0}
    )
    for e in combined:
        m = month_of(e.get("form_ts"))
        if not m or m < "2025-01":
            continue
        fq = float(e.get("form_q") or 0)
        comb_month[m]["n"] += 1
        comb_month[m]["form_q"] += fq
        comb_month[m]["peak_q"] += float(e.get("peak_q") or 0)
        comb_month[m]["upside_q"] += fq

    # Relative band width for A2
    a2_width: dict[str, dict] = defaultdict(lambda: {"n": 0, "form_q": 0.0})
    for e in collapse_max_form(covers_by_fam.get("A2", [])):
        lo = e.get("low_threshold")
        hi = e.get("high_threshold")
        try:
            lo_f, hi_f = float(lo), float(hi)
        except (TypeError, ValueError):
            continue
        if lo_f <= 0:
            continue
        rel = (hi_f - lo_f) / lo_f
        if rel < 0.1:
            bucket = "lt_10pct"
        elif rel < 0.5:
            bucket = "10_50pct"
        else:
            bucket = "ge_50pct"
        a2_width[bucket]["n"] += 1
        a2_width[bucket]["form_q"] += float(e.get("form_q") or 0)

    out = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "note": (
            "upside_q = form_q (= extra $1 if lands in overlap). "
            "Max payout if all in-band = 2 * form_q."
        ),
        "by_family_monthly": by_fam_month,
        "combined_monthly": {m: v for m, v in sorted(comb_month.items())},
        "theme_monthly": {
            th: {m: v for m, v in sorted(months.items()) if m >= "2025-01"}
            for th, months in sorted(theme_month.items())
        },
        "a2_rel_width_buckets": dict(a2_width),
        "lifetime_combined": {
            "form_q": sum(float(e.get("form_q") or 0) for e in combined),
            "peak_q": sum(float(e.get("peak_q") or 0) for e in combined),
            "upside_q": sum(float(e.get("form_q") or 0) for e in combined),
            "n": len(combined),
        },
    }
    write_json(out_dir / "floor-ablations-product.json", out)
    return out


def build_summary(
    bags_cal: dict,
    combined: dict,
    duration: dict,
    who: dict,
    product: dict,
    out_dir: Path,
) -> dict:
    def mnum(x: object) -> float | None:
        if x is None:
            return None
        if isinstance(x, (int, float)):
            return float(x)
        return None

    anchors = bags_cal.get("anchors") or []
    jul = next((a for a in anchors if a["date"] == "2026-07-23"), None)
    mar = next((a for a in anchors if a["date"] == "2026-03-26"), None)

    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "scope": "local_compute_only_no_fleet_no_api",
        "headline": {
            "bags_peak_capital_held_peak_q": (bags_cal.get("peaks") or {}).get("peak_q"),
            "bags_peak_capital_held_form_q": (bags_cal.get("peaks") or {}).get("form_q"),
            "bags_peak_capital_held_last_q": (bags_cal.get("peaks") or {}).get("last_q"),
            "covers_peak_capital_held_form_q": (combined.get("peaks") or {}).get(
                "covers_form_bags_rule"
            ),
            "covers_peak_capital_held_peak_q": (combined.get("peaks") or {}).get(
                "covers_peak_bags_rule"
            ),
            "combined_peak_sum_form": (combined.get("peaks") or {}).get("sum_form_bags_rule"),
            "combined_peak_sum_peak": (combined.get("peaks") or {}).get("sum_peak_bags_rule"),
            "anchor_2026_03_26": mar,
            "anchor_2026_07_23": jul,
            "wc_split_peaks": (bags_cal.get("wc_peaks"), bags_cal.get("non_wc_peaks")),
            "wallet_overlap": who.get("wallet_overlap"),
            "covers_lifetime_upside_q": (product.get("lifetime_combined") or {}).get("upside_q"),
        },
        "artifacts": [
            "floor-ablations-bags-calendar.json",
            "floor-ablations-wc-split.json",
            "floor-ablations-combined-calendar.json",
            "floor-ablations-size-tiers.json",
            "floor-ablations-duration.json",
            "floor-ablations-who.json",
            "floor-ablations-product.json",
            "floor-ablations-summary.json",
        ],
    }
    write_json(out_dir / "floor-ablations-summary.json", summary)
    return summary


def load_strict_b1_groups(path: Path | None) -> set[str] | None:
    if path is None or not path.exists():
        return None
    data = json.loads(path.read_text(encoding="utf-8"))
    groups = data.get("groups") or data.get("group_ids") or []
    out: set[str] = set()
    if isinstance(groups, list):
        for g in groups:
            if isinstance(g, dict):
                gid = g.get("group_id") or g.get("id")
                if gid is not None:
                    out.add(str(gid))
            else:
                out.add(str(g))
    elif isinstance(groups, dict):
        out = {str(k) for k in groups}
    return out or None


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--bags", type=Path, required=True)
    ap.add_argument("--a2", type=Path, required=True)
    ap.add_argument("--b1", type=Path, required=True)
    ap.add_argument("--c2", type=Path, required=True)
    ap.add_argument("--strict-b1-catalog", type=Path, default=None)
    ap.add_argument("--out-dir", type=Path, required=True)
    args = ap.parse_args()

    asof = int(datetime.now(tz=timezone.utc).timestamp())
    print("loading bags…", flush=True)
    bags = load_jsonl(args.bags)
    print(f"  {len(bags)} bags", flush=True)
    print("loading covers…", flush=True)
    covers = {
        "A2": load_jsonl(args.a2),
        "B1": load_jsonl(args.b1),
        "C2": load_jsonl(args.c2),
    }
    for fam, eps in covers.items():
        print(f"  {fam}: {len(eps)}", flush=True)

    strict = load_strict_b1_groups(args.strict_b1_catalog)
    print(f"strict B1 groups: {len(strict) if strict else None}", flush=True)

    print("1/5 bags calendar + WC…", flush=True)
    bags_cal = bags_calendar_and_wc(bags, asof, args.out_dir)
    print("2/5 covers + combined + size tiers…", flush=True)
    combined = covers_and_combined(bags, covers, asof, args.out_dir)
    print("3/5 duration…", flush=True)
    duration = duration_ablations(bags, covers, asof, args.out_dir)
    print("4/5 who…", flush=True)
    who = who_ablations(bags, covers, strict, asof, args.out_dir)
    print("5/5 product…", flush=True)
    product = product_ablations(covers, args.out_dir)
    summary = build_summary(bags_cal, combined, duration, who, product, args.out_dir)

    # Compact stdout
    h = summary["headline"]
    print(
        json.dumps(
            {
                "wrote": str(args.out_dir),
                "bags_peak_form": (h.get("bags_peak_capital_held_form_q") or {}).get("capital_held"),
                "bags_peak_peak": (h.get("bags_peak_capital_held_peak_q") or {}).get("capital_held"),
                "combined_sum_peak": (h.get("combined_peak_sum_peak") or {}).get(
                    "sum_peak_bags_rule"
                ),
                "jul23": h.get("anchor_2026_07_23"),
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
