#!/usr/bin/env python3
"""Find wallets currently holding BOTH legs of A2 pairs (true stacker stock),
compare to NegRisk-seeded episode wallets, and optionally replay activity.
"""

from __future__ import annotations

import argparse
import json
import random
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import stackables_study as study  # noqa: E402

UA = "emmett-public-collect/stackables-dual-leg/0.1"
DATA = "https://data-api.polymarket.com"
GAMMA = "https://gamma-api.polymarket.com"


def http_get(url: str, params: dict | None = None, timeout: float = 45.0) -> object:
    if params:
        url = f"{url}?{urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})}"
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


def holders_for_asset_via_condition(condition_id: str, limit: int) -> dict[str, float]:
    """Return proxyWallet -> amount for all outcome tokens in a market."""
    payload = http_get(f"{DATA}/holders", {"market": condition_id, "limit": limit})
    out: dict[str, float] = {}
    rows = payload if isinstance(payload, list) else []
    for row in rows:
        if not isinstance(row, dict):
            continue
        for h in row.get("holders") or []:
            if not isinstance(h, dict):
                continue
            w = h.get("proxyWallet")
            if not w:
                continue
            out[str(w).lower()] = float(h.get("amount") or 0)
    return out


def asset_to_condition(catalog_group: dict) -> dict[str, str]:
    """Best-effort: Gamma event markets → map token id → conditionId."""
    slug = catalog_group["event_slug"]
    data = http_get(f"{GAMMA}/events", {"slug": slug})
    if not isinstance(data, list) or not data:
        return {}
    mapping: dict[str, str] = {}
    for m in data[0].get("markets") or []:
        cid = str(m.get("conditionId") or "")
        clob = m.get("clobTokenIds")
        tokens = []
        if isinstance(clob, str):
            try:
                tokens = json.loads(clob)
            except json.JSONDecodeError:
                tokens = []
        elif isinstance(clob, list):
            tokens = clob
        for t in tokens:
            mapping[str(t)] = cid
    return mapping


def collapsed_wallets_by_event(episodes: Path) -> dict[str, set[str]]:
    out: dict[str, set[str]] = defaultdict(set)
    with episodes.open(encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                e = json.loads(line)
                out[e["event_slug"]].add(e["wallet"].lower())
    return dict(out)


def event_form_q(episodes: Path) -> dict[str, float]:
    best: dict[tuple[str, str], float] = {}
    with episodes.open(encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            e = json.loads(line)
            k = (e["wallet"].lower(), e["event_slug"])
            q = float(e["form_q"])
            best[k] = max(best.get(k, 0.0), q)
    out: dict[str, float] = defaultdict(float)
    for (_w, ev), q in best.items():
        out[ev] += q
    return dict(out)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--episodes", type=Path, required=True)
    ap.add_argument("--catalog", type=Path, required=True)
    ap.add_argument("--top-events", type=int, default=8)
    ap.add_argument("--pairs-per-event", type=int, default=3)
    ap.add_argument("--holders-limit", type=int, default=1000)
    ap.add_argument("--min-q", type=float, default=1.0)
    ap.add_argument("--output", type=Path, required=True)
    args = ap.parse_args()

    catalog = json.loads(args.catalog.read_text(encoding="utf-8"))
    groups_by_ev: dict[str, list[dict]] = defaultdict(list)
    for g in catalog.get("groups") or []:
        if g.get("kind") != "A2_above_yes_no_above":
            continue
        groups_by_ev[g["event_slug"]].append(g)

    fq = event_form_q(args.episodes)
    ours = collapsed_wallets_by_event(args.episodes)
    top = [s for s, _ in sorted(fq.items(), key=lambda x: -x[1])[: args.top_events]]

    event_rows = []
    all_dual_new: set[str] = set()
    all_dual: set[str] = set()

    for slug in top:
        groups = sorted(
            groups_by_ev.get(slug, []),
            key=lambda g: abs(float(g["high_threshold"]) - float(g["low_threshold"])),
        )
        # prefer mid-width bands; take first N after sorting by width ascending then pick diverse
        if not groups:
            continue
        # take evenly spaced pairs
        step = max(1, len(groups) // args.pairs_per_event)
        picked = groups[::step][: args.pairs_per_event]
        token_map = asset_to_condition(picked[0])
        dual: set[str] = set()
        pair_details = []
        for g in picked:
            legs = {leg["role"]: leg for leg in g.get("legs") or []}
            low = legs.get("yes_above_low") or {}
            high = legs.get("no_above_high") or {}
            ya, na = str(low.get("asset") or ""), str(high.get("asset") or "")
            # holders API is per conditionId; NO of high means outcomeIndex 1 holders
            # Simpler approach: get both markets' holders and intersect wallets with
            # positive size on the specific tokens via nested token rows.
            cid_low = token_map.get(ya)
            cid_high = token_map.get(na)
            if not cid_low or not cid_high:
                # refresh map once
                token_map = asset_to_condition(g)
                cid_low = token_map.get(ya)
                cid_high = token_map.get(na)
            if not cid_low or not cid_high:
                pair_details.append({"group_id": g["group_id"], "error": "no_cid"})
                continue

            def holders_for_token(cid: str, asset: str) -> dict[str, float]:
                payload = http_get(f"{DATA}/holders", {"market": cid, "limit": args.holders_limit})
                out: dict[str, float] = {}
                for row in payload if isinstance(payload, list) else []:
                    if not isinstance(row, dict):
                        continue
                    if str(row.get("token") or "") != asset:
                        continue
                    for h in row.get("holders") or []:
                        if isinstance(h, dict) and h.get("proxyWallet"):
                            out[str(h["proxyWallet"]).lower()] = float(h.get("amount") or 0)
                return out

            h_low = holders_for_token(cid_low, ya)
            # NO of high market: holders on the other token of that market
            payload_h = http_get(f"{DATA}/holders", {"market": cid_high, "limit": args.holders_limit})
            h_no: dict[str, float] = {}
            for row in payload_h if isinstance(payload_h, list) else []:
                if not isinstance(row, dict):
                    continue
                tok = str(row.get("token") or "")
                if tok == na or tok != ya:  # prefer exact NO asset match
                    if tok == na:
                        for h in row.get("holders") or []:
                            if isinstance(h, dict) and h.get("proxyWallet"):
                                h_no[str(h["proxyWallet"]).lower()] = float(h.get("amount") or 0)
            # if na not found, take outcomeIndex==1 token row
            if not h_no:
                for row in payload_h if isinstance(payload_h, list) else []:
                    if not isinstance(row, dict):
                        continue
                    holders = row.get("holders") or []
                    if holders and isinstance(holders[0], dict) and holders[0].get("outcomeIndex") == 1:
                        for h in holders:
                            if isinstance(h, dict) and h.get("proxyWallet"):
                                h_no[str(h["proxyWallet"]).lower()] = float(h.get("amount") or 0)
                        break

            both = {
                w: min(h_low[w], h_no[w])
                for w in set(h_low) & set(h_no)
                if min(h_low[w], h_no[w]) >= args.min_q
            }
            dual |= set(both)
            pair_details.append(
                {
                    "group_id": g["group_id"],
                    "low_holders": len(h_low),
                    "no_high_holders": len(h_no),
                    "dual_holders": len(both),
                    "dual_q_sum": sum(both.values()),
                }
            )
            print(
                f"  {slug} {g['group_id'][-40:]} dual={len(both)} q_sum={sum(both.values()):.0f}",
                flush=True,
            )

        ours_ev = ours.get(slug, set())
        new = dual - ours_ev
        all_dual |= dual
        all_dual_new |= new
        event_rows.append(
            {
                "event_slug": slug,
                "our_wallets": len(ours_ev),
                "dual_leg_holders_now": len(dual),
                "dual_new_vs_seed": len(new),
                "coverage_of_dual": (len(dual & ours_ev) / len(dual)) if dual else None,
                "pairs": pair_details,
            }
        )
        print(
            f"{slug}: dual={len(dual)} ours={len(ours_ev)} new={len(new)} "
            f"cov={(len(dual & ours_ev)/len(dual) if dual else None)}",
            flush=True,
        )

    out = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "caveat": (
            "Current dual-leg holder stock on open/residual books — not historical form_q. "
            "Closed ladders often have few simultaneous dual holders."
        ),
        "events": event_rows,
        "total_dual_unique": len(all_dual),
        "total_dual_new_vs_a2_seed": len(all_dual_new),
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: out[k] for k in ("total_dual_unique", "total_dual_new_vs_a2_seed")}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
