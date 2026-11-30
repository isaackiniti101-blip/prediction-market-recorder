#!/usr/bin/env python3
"""Overnight remaining-window ablations for stackables (local, no fleet).

Outputs:
  - overlap-band ($2) economics
  - cross-family wallet intersection matrix
  - wallet concentration (top-N share / Gini)
  - event TAM rankings
  - strict-B1 quality re-slice
"""

from __future__ import annotations

import argparse
import json
import math
import re
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path


def load_eps(path: Path) -> list[dict]:
    out: list[dict] = []
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                out.append(json.loads(line))
    return out


def collapsed_best(eps: list[dict]) -> dict[tuple[str, str], float]:
    best: dict[tuple[str, str], float] = {}
    for e in eps:
        key = (e["wallet"].lower(), e["event_slug"])
        q = float(e["form_q"])
        best[key] = max(best.get(key, 0.0), q)
    return best


def wallet_totals(best: dict[tuple[str, str], float]) -> dict[str, float]:
    tot: dict[str, float] = defaultdict(float)
    for (w, _ev), q in best.items():
        tot[w] += q
    return dict(tot)


def gini(values: list[float]) -> float | None:
    xs = sorted(v for v in values if v > 0)
    if not xs:
        return None
    n = len(xs)
    total = sum(xs)
    if total <= 0:
        return None
    cum = 0.0
    for i, v in enumerate(xs, start=1):
        cum += i * v
    return (2.0 * cum) / (n * total) - (n + 1) / n


def concentration(tot: dict[str, float]) -> dict:
    vals = sorted(tot.values(), reverse=True)
    s = sum(vals) or 1.0
    def share(k: int) -> float:
        return sum(vals[:k]) / s if vals else 0.0
    return {
        "wallets": len(vals),
        "form_q_sum": sum(vals),
        "top1_share": share(1),
        "top10_share": share(10),
        "top50_share": share(50),
        "top100_share": share(100),
        "gini": gini(vals),
    }


def band_economics(eps: list[dict], family: str) -> dict:
    """$1 floor / $2 overlap: upside capital = form_q (extra $1 if in band)."""
    best_pair: dict[tuple[str, str, str], dict] = {}
    for e in eps:
        key = (e["wallet"].lower(), e["event_slug"], e["group_id"])
        q = float(e["form_q"])
        prev = best_pair.get(key)
        if prev is None or q > prev["form_q"]:
            lo = e.get("low_threshold")
            hi = e.get("high_threshold")
            width = None
            rel = None
            try:
                if lo is not None and hi is not None:
                    lo_f, hi_f = float(lo), float(hi)
                    # date strings in B1 are ISO-like in group_id; thresholds may be epoch or numeric
                    if math.isfinite(lo_f) and math.isfinite(hi_f) and hi_f > lo_f:
                        width = hi_f - lo_f
                        rel = width / abs(lo_f) if lo_f != 0 else None
            except (TypeError, ValueError):
                width = None
            best_pair[key] = {
                "form_q": q,
                "width": width,
                "rel_width": rel,
                "floor_units": float(e.get("floor_units") or 1),
                "max_units": float(e.get("max_units") or 2),
            }

    # collapsed to (wallet, event): keep max form_q episode's economics
    best_ev: dict[tuple[str, str], dict] = {}
    for (w, ev, _gid), row in best_pair.items():
        key = (w, ev)
        prev = best_ev.get(key)
        if prev is None or row["form_q"] > prev["form_q"]:
            best_ev[key] = row

    form_q = sum(r["form_q"] for r in best_ev.values())
    # product pays $1 always + $1 extra in band → upside-if-in-band capital = form_q
    upside = form_q
    floor_notional = form_q  # $1 * q
    max_notional = form_q * 2.0  # if every set lands in overlap

    widths = [r["width"] for r in best_ev.values() if r["width"] is not None]
    widths_sorted = sorted(widths)

    def pct(p: float) -> float | None:
        if not widths_sorted:
            return None
        i = min(len(widths_sorted) - 1, max(0, int(round(p * (len(widths_sorted) - 1)))))
        return widths_sorted[i]

    # bucket by relative width when available (A2 numeric ladders)
    buckets = {"lt_10pct": 0.0, "10_50pct": 0.0, "50_100pct": 0.0, "ge_100pct": 0.0, "unknown": 0.0}
    for r in best_ev.values():
        rw = r["rel_width"]
        q = r["form_q"]
        if rw is None:
            buckets["unknown"] += q
        elif rw < 0.10:
            buckets["lt_10pct"] += q
        elif rw < 0.50:
            buckets["10_50pct"] += q
        elif rw < 1.0:
            buckets["50_100pct"] += q
        else:
            buckets["ge_100pct"] += q

    return {
        "family": family,
        "collapsed_sets": len(best_ev),
        "form_q_floor_notional": floor_notional,
        "upside_if_in_band_capital": upside,
        "max_payout_notional_if_all_in_band": max_notional,
        "width_n": len(widths),
        "width_p50": pct(0.5),
        "width_p90": pct(0.9),
        "rel_width_form_q_buckets": buckets,
    }


STRICT_BY = re.compile(r"(?:^|-)by(?:-|$)", re.I)
NOISY_YEAR = re.compile(r"(?:out-in-\d{4}|in-20\d{2}$|before-20\d{2})", re.I)


def b1_quality(eps: list[dict]) -> dict:
    best = collapsed_best(eps)

    def slice_pred(pred):
        rows = {k: q for k, q in best.items() if pred(k[1])}
        return {"sets": len(rows), "form_q": sum(rows.values()), "wallets": len({w for w, _ in rows})}

    return {
        "all": slice_pred(lambda _s: True),
        "strict_by_slug": slice_pred(lambda s: bool(STRICT_BY.search(s))),
        "noisy_yearish": slice_pred(lambda s: bool(NOISY_YEAR.search(s))),
        "strict_by_and_not_noisy": slice_pred(
            lambda s: bool(STRICT_BY.search(s)) and not bool(NOISY_YEAR.search(s))
        ),
    }


def event_tam(best: dict[tuple[str, str], float], top_n: int = 25) -> list[dict]:
    by_ev: dict[str, float] = defaultdict(float)
    wallets: dict[str, set[str]] = defaultdict(set)
    for (w, ev), q in best.items():
        by_ev[ev] += q
        wallets[ev].add(w)
    rows = sorted(by_ev.items(), key=lambda x: -x[1])[:top_n]
    return [
        {"event_slug": ev, "collapsed_form_q": q, "wallets": len(wallets[ev])}
        for ev, q in rows
    ]


def cross_family(sets: dict[str, dict[tuple[str, str], float]]) -> dict:
    wallets = {fam: {w for (w, _ev) in best} for fam, best in sets.items()}
    fams = sorted(wallets)
    matrix = {}
    for a in fams:
        for b in fams:
            if a <= b:
                inter = wallets[a] & wallets[b]
                matrix[f"{a}∩{b}"] = len(inter)
    a2, b1, c2 = wallets.get("A2", set()), wallets.get("B1", set()), wallets.get("C2", set())
    # form_q on intersection wallets (sum across families of their collapsed totals)
    def tot_for(fam: str, ws: set[str]) -> float:
        return sum(q for (w, _ev), q in sets[fam].items() if w in ws)

    stackers_ab = a2 & b1
    stackers_all = a2 & b1 & c2
    return {
        "wallet_counts": {f: len(wallets[f]) for f in fams},
        "intersection_wallet_counts": matrix,
        "A2∩B1_wallets": len(stackers_ab),
        "A2∩B1∩C2_wallets": len(stackers_all),
        "A2∩B1_form_q_sum_A2": tot_for("A2", stackers_ab) if "A2" in sets else 0.0,
        "A2∩B1_form_q_sum_B1": tot_for("B1", stackers_ab) if "B1" in sets else 0.0,
        "only_A2": len(a2 - b1 - c2),
        "only_B1": len(b1 - a2 - c2),
        "only_C2": len(c2 - a2 - b1),
        "A2∪B1∪C2": len(a2 | b1 | c2),
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--a2", type=Path, required=True)
    ap.add_argument("--b1", type=Path, required=True)
    ap.add_argument("--c2", type=Path, required=True)
    ap.add_argument("--output", type=Path, required=True)
    args = ap.parse_args()

    families = {
        "A2": load_eps(args.a2),
        "B1": load_eps(args.b1),
        "C2": load_eps(args.c2),
    }
    bests = {fam: collapsed_best(eps) for fam, eps in families.items()}

    # combined collapsed (disjoint events — max across families per wallet,event)
    combined: dict[tuple[str, str], float] = {}
    fam_of: dict[tuple[str, str], str] = {}
    for fam, best in bests.items():
        for k, q in best.items():
            if k not in combined or q > combined[k]:
                combined[k] = q
                fam_of[k] = fam
            elif q == combined[k] and fam < fam_of.get(k, fam):
                fam_of[k] = fam

    out = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "band_economics": {fam: band_economics(eps, fam) for fam, eps in families.items()},
        "cross_family": cross_family(bests),
        "concentration": {
            fam: concentration(wallet_totals(best)) for fam, best in bests.items()
        },
        "concentration_combined": concentration(wallet_totals(combined)),
        "b1_quality": b1_quality(families["B1"]),
        "event_tam": {fam: event_tam(best) for fam, best in bests.items()},
        "combined_headline": {
            "collapsed_sets": len(combined),
            "form_q": sum(combined.values()),
            "wallets": len({w for w, _ in combined}),
        },
    }

    # combined with strict B1 only
    b1_strict_eps = [
        e
        for e in families["B1"]
        if STRICT_BY.search(e["event_slug"] or "") and not NOISY_YEAR.search(e["event_slug"] or "")
    ]
    bests_strict = {
        "A2": bests["A2"],
        "B1": collapsed_best(b1_strict_eps),
        "C2": bests["C2"],
    }
    combined_s: dict[tuple[str, str], float] = {}
    for fam, best in bests_strict.items():
        for k, q in best.items():
            combined_s[k] = max(combined_s.get(k, 0.0), q)
    out["combined_strict_b1"] = {
        "collapsed_sets": len(combined_s),
        "form_q": sum(combined_s.values()),
        "wallets": len({w for w, _ in combined_s}),
        "b1_slice": out["b1_quality"]["strict_by_and_not_noisy"],
    }

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({
        "wrote": str(args.output),
        "combined": out["combined_headline"],
        "strict": out["combined_strict_b1"],
        "cross": {
            k: out["cross_family"][k]
            for k in ("A2∩B1_wallets", "A2∩B1∩C2_wallets", "A2∪B1∪C2")
        },
        "band_A2_upside": out["band_economics"]["A2"]["upside_if_in_band_capital"],
    }, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
