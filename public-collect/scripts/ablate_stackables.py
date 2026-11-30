#!/usr/bin/env python3
"""Ablations on merged stackables episodes vs NegRisk bag summary."""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path


def load_episodes(path: Path) -> list[dict]:
    out = []
    with path.open(encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                out.append(json.loads(line))
    return out


def form_year(ts: int) -> int:
    return datetime.fromtimestamp(ts, tz=timezone.utc).year


def collapsed(eps: list[dict]) -> tuple[int, float]:
    best: dict[tuple[str, str], float] = {}
    for e in eps:
        key = (e["wallet"], e["event_slug"])
        q = float(e["form_q"])
        best[key] = max(best.get(key, 0.0), q)
    return len(best), sum(best.values())


def rung_index_map(catalog: dict) -> dict[str, dict[float, int]]:
    """event_slug -> threshold -> ordered index among unique above rungs."""
    by_event: dict[str, set[float]] = defaultdict(set)
    for g in catalog.get("groups") or []:
        if g.get("kind") != "A2_above_yes_no_above":
            continue
        slug = g["event_slug"]
        by_event[slug].add(float(g["low_threshold"]))
        by_event[slug].add(float(g["high_threshold"]))
    out: dict[str, dict[float, int]] = {}
    for slug, ths in by_event.items():
        ordered = sorted(ths)
        out[slug] = {t: i for i, t in enumerate(ordered)}
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--episodes", type=Path, required=True)
    ap.add_argument("--catalog", type=Path, default=Path("data/stackables_catalog.json"))
    ap.add_argument(
        "--bags-summary",
        type=Path,
        default=Path("data/negrisk-temporal-merged/summary.json"),
    )
    ap.add_argument("--output", type=Path, required=True)
    args = ap.parse_args()

    eps = load_episodes(args.episodes)
    catalog = json.loads(args.catalog.read_text(encoding="utf-8")) if args.catalog.exists() else {}
    bags = (
        json.loads(args.bags_summary.read_text(encoding="utf-8"))
        if args.bags_summary.exists()
        else {}
    )
    rungs = rung_index_map(catalog)

    def slice_metrics(rows: list[dict]) -> dict:
        n_sets, form_c = collapsed(rows)
        return {
            "episodes_pair_level": len(rows),
            "wallets": len({e["wallet"] for e in rows}),
            "events": len({e["event_slug"] for e in rows}),
            "form_q_sum_pair_level": sum(float(e["form_q"]) for e in rows),
            "peak_q_sum_pair_level": sum(float(e["peak_q"]) for e in rows),
            "collapsed_wallet_event_sets": n_sets,
            "collapsed_form_q_sum": form_c,
            "kinds": dict(Counter(e.get("kind") or rows and "unknown" for e in rows))
            if any("kind" in e for e in rows)
            else None,
        }

    # kind may be absent on v1 episodes — infer from group_id
    for e in eps:
        if "kind" not in e:
            gid = e.get("group_id") or ""
            if "double_chance" in gid or "no_win_" in gid or gid.startswith("c2:") or "|1x|" in gid.lower():
                e["kind"] = "C2_double_chance"
            elif "no_by:" in gid or "|yes_by:" in gid:
                e["kind"] = "B1_by_yes_no_by"
            elif "|above:" in gid and "|no_above:" in gid:
                e["kind"] = "A2_above_yes_no_above"
            elif "below" in gid:
                e["kind"] = "A1_above_below"
            elif "over" in gid or "under" in gid:
                e["kind"] = "A3_over_under"
            else:
                # C2 bake uses event slug as group_id often
                e["kind"] = "C2_double_chance" if "vs" in gid or "-vs-" in gid else "unknown"

    all_m = slice_metrics(eps)
    y2026 = [e for e in eps if form_year(int(e["form_ts"])) == 2026]
    cuts = {}
    for thr in (1, 5, 25, 100):
        rows = [e for e in eps if float(e["form_q"]) >= thr]
        cuts[str(thr)] = slice_metrics(rows)

    adjacent = []
    non_adj = []
    for e in eps:
        if e.get("kind") != "A2_above_yes_no_above":
            continue
        idx = rungs.get(e["event_slug"]) or {}
        lo = float(e["low_threshold"])
        hi = float(e["high_threshold"])
        if lo in idx and hi in idx and idx[hi] == idx[lo] + 1:
            adjacent.append(e)
        else:
            non_adj.append(e)

    by_kind = {}
    for kind, rows in defaultdict(list, {k: [] for k in set(e["kind"] for e in eps)}).items():
        pass
    kind_map: dict[str, list] = defaultdict(list)
    for e in eps:
        kind_map[e["kind"]].append(e)
    for kind, rows in sorted(kind_map.items()):
        by_kind[kind] = slice_metrics(rows)

    pair = all_m["form_q_sum_pair_level"]
    coll = all_m["collapsed_form_q_sum"]
    shrink = (pair / coll) if coll else None

    bag_form = bags.get("form_q_sum")
    if bag_form is None:
        # try cohort sum
        bag_form = sum(
            (v.get("form_q_sum") or 0)
            for v in (bags.get("cohorts_by_formation_year") or {}).values()
        ) or None
    bag_eps = bags.get("episodes")
    bag_wallets = bags.get("wallets_with_bag_episodes")

    out = {
        "study": "stackables_ablations",
        "n_episodes_loaded": len(eps),
        "all": all_m,
        "y2026": slice_metrics(y2026),
        "min_q_cuts_form_q": cuts,
        "adjacent_a2": slice_metrics(adjacent),
        "nonadjacent_a2": slice_metrics(non_adj),
        "by_kind": by_kind,
        "pair_to_collapsed_form_q_ratio": shrink,
        "vs_bags": {
            "bag_episodes": bag_eps,
            "bag_wallets": bag_wallets,
            "bag_form_q_sum": bag_form,
            "stack_collapsed_sets": all_m["collapsed_wallet_event_sets"],
            "stack_collapsed_form_q": all_m["collapsed_form_q_sum"],
            "stack_wallets": all_m["wallets"],
            "stack_form_q_as_pct_bag_form_q": (
                100.0 * all_m["collapsed_form_q_sum"] / bag_form
                if bag_form
                else None
            ),
            "notes": [
                "Stackable universe is NegRisk-seeded → lower bound vs true Poly range holders.",
                "Bags are ME $1 floor; stackables are cover-with-overlap $1/$2.",
            ],
        },
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(out, indent=2), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
