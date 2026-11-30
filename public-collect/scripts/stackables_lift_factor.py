#!/usr/bin/env python3
"""Estimate NegRisk-seed undercount via current /holders on top stackable events.

Caveat: holders is a *stock* snapshot (often residual on closed markets), not historical
activity. This measures wallet-touch coverage on listed markets vs our NegRisk-seeded
collapsed wallets — a lower-bound lift hint, not a census of historical stackers.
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
from pathlib import Path

UA = "emmett-public-collect/stackables-lift/0.1"
GAMMA = "https://gamma-api.polymarket.com"
DATA = "https://data-api.polymarket.com"


def http_get(url: str, params: dict | None = None, timeout: float = 45.0) -> object:
    if params:
        url = f"{url}?{urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})}"
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    last: Exception | None = None
    for attempt in range(6):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            last = exc
            if exc.code not in {408, 429, 500, 502, 503, 504}:
                raise
            time.sleep(min(25.0, 1.6**attempt + random.random()))
        except (TimeoutError, urllib.error.URLError) as exc:
            last = exc
            time.sleep(min(25.0, 1.6**attempt + random.random()))
    assert last is not None
    raise last


def extract_holders(payload: object, limit: int) -> set[str]:
    wallets: set[str] = set()
    rows: list = payload if isinstance(payload, list) else (
        (payload.get("holders") or payload.get("data") or [payload])
        if isinstance(payload, dict)
        else []
    )
    for row in rows:
        if not isinstance(row, dict):
            continue
        nested = row.get("holders")
        if isinstance(nested, list):
            for holder in nested:
                if isinstance(holder, dict):
                    w = holder.get("proxyWallet") or holder.get("user") or holder.get("address")
                    if w:
                        wallets.add(str(w).lower())
                        if len(wallets) >= limit:
                            return wallets
            continue
        w = row.get("proxyWallet") or row.get("user") or row.get("address") or row.get("wallet")
        if w:
            wallets.add(str(w).lower())
            if len(wallets) >= limit:
                return wallets
    return wallets


def collapsed_by_event(episodes: Path) -> dict[str, set[str]]:
    by_ev: dict[str, set[str]] = defaultdict(set)
    with episodes.open(encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            e = json.loads(line)
            by_ev[e["event_slug"]].add(e["wallet"].lower())
    return dict(by_ev)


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


def condition_ids_for_slug(slug: str) -> list[str]:
    data = http_get(f"{GAMMA}/events", {"slug": slug})
    if not isinstance(data, list) or not data:
        return []
    ev = data[0]
    cids: list[str] = []
    for m in ev.get("markets") or []:
        if not isinstance(m, dict):
            continue
        cid = str(m.get("conditionId") or "")
        if cid:
            cids.append(cid)
    return cids


def holders_for_event(slug: str, holders_limit: int, workers: int) -> tuple[set[str], int, str | None]:
    try:
        cids = condition_ids_for_slug(slug)
    except Exception as exc:  # noqa: BLE001
        return set(), 0, f"gamma:{exc}"
    if not cids:
        return set(), 0, "no_markets"
    all_w: set[str] = set()
    err: str | None = None

    def one(cid: str) -> set[str]:
        payload = http_get(f"{DATA}/holders", {"market": cid, "limit": holders_limit})
        return extract_holders(payload, holders_limit)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futs = {pool.submit(one, cid): cid for cid in cids}
        for fut in as_completed(futs):
            try:
                all_w |= fut.result()
            except Exception as exc:  # noqa: BLE001
                err = f"holders:{exc}"
    return all_w, len(cids), err


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--episodes", type=Path, required=True)
    ap.add_argument("--family", required=True)
    ap.add_argument("--top-k", type=int, default=12)
    ap.add_argument("--holders-limit", type=int, default=1000)
    ap.add_argument("--workers", type=int, default=6)
    ap.add_argument("--output", type=Path, required=True)
    args = ap.parse_args()

    form_q = event_form_q(args.episodes)
    our = collapsed_by_event(args.episodes)
    top = sorted(form_q.items(), key=lambda x: -x[1])[: args.top_k]

    rows = []
    lifts = []
    for i, (slug, q) in enumerate(top, start=1):
        print(f"[{args.family} {i}/{len(top)}] {slug} form_q={q:.0f}", flush=True)
        holders, n_markets, err = holders_for_event(slug, args.holders_limit, args.workers)
        ours = our.get(slug, set())
        inter = ours & holders
        # lift among observed holders: how many holders we missed in NegRisk seed
        lift = (len(holders) / len(ours)) if ours and holders else None
        coverage = (len(inter) / len(holders)) if holders else None
        row = {
            "event_slug": slug,
            "collapsed_form_q": q,
            "our_wallets": len(ours),
            "holder_wallets_snapshot": len(holders),
            "overlap": len(inter),
            "markets": n_markets,
            "lift_holders_over_ours": lift,
            "our_coverage_of_holders": coverage,
            "error": err,
        }
        rows.append(row)
        if lift is not None:
            lifts.append(lift)
        print(
            f"  ours={len(ours)} holders={len(holders)} overlap={len(inter)} "
            f"lift={lift} cov={coverage} err={err}",
            flush=True,
        )

    out = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "family": args.family,
        "caveat": (
            "Holders API is a stock snapshot (residual on closed markets). "
            "Not historical stackable holders; measures touch-coverage gap only."
        ),
        "top_k": args.top_k,
        "events": rows,
        "median_lift": sorted(lifts)[len(lifts) // 2] if lifts else None,
        "mean_lift": (sum(lifts) / len(lifts)) if lifts else None,
        "events_with_lift": len(lifts),
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"wrote": str(args.output), "median_lift": out["median_lift"], "mean_lift": out["mean_lift"]}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
