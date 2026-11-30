#!/usr/bin/env python3
"""Sample non-NegRisk-seeded holders and replay A2 stackables via public /activity.

No fleet: pulls holders on top events, drops wallets already in our merged episodes,
fetches Data API activity, reconstructs stackable episodes against the A2 catalog
(optionally restricted to those events).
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
import stackables_lift_factor as lift  # noqa: E402
import stackables_study as study  # noqa: E402

UA = "emmett-public-collect/stackables-sample-expand/0.1"
DATA = "https://data-api.polymarket.com"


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


def fetch_activity(wallet: str, *, max_pages: int, page_limit: int = 500) -> list[dict]:
    rows: list[dict] = []
    offset = 0
    for _ in range(max_pages):
        batch = http_get(
            f"{DATA}/activity",
            {"user": wallet, "limit": page_limit, "offset": offset},
        )
        if not isinstance(batch, list) or not batch:
            break
        rows.extend(batch)
        if len(batch) < page_limit:
            break
        offset += page_limit
    return rows


def known_wallets(episodes: Path) -> set[str]:
    out: set[str] = set()
    with episodes.open(encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                out.add(json.loads(line)["wallet"].lower())
    return out


def top_event_slugs(episodes: Path, k: int) -> list[str]:
    fq = lift.event_form_q(episodes)
    return [s for s, _ in sorted(fq.items(), key=lambda x: -x[1])[:k]]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--episodes", type=Path, required=True)
    ap.add_argument("--catalog", type=Path, required=True)
    ap.add_argument("--top-events", type=int, default=6)
    ap.add_argument("--sample-wallets", type=int, default=400)
    ap.add_argument("--holders-limit", type=int, default=800)
    ap.add_argument("--activity-pages", type=int, default=3)
    ap.add_argument("--workers", type=int, default=12)
    ap.add_argument("--output", type=Path, required=True)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    rng = random.Random(args.seed)
    known = known_wallets(args.episodes)
    slugs = top_event_slugs(args.episodes, args.top_events)
    print(f"top events: {slugs}", flush=True)

    candidates: set[str] = set()
    for slug in slugs:
        holders, n_mkt, err = lift.holders_for_event(slug, args.holders_limit, 8)
        new = holders - known
        print(
            f"  {slug}: holders={len(holders)} new={len(new)} markets={n_mkt} err={err}",
            flush=True,
        )
        candidates |= new

    cand_list = sorted(candidates)
    rng.shuffle(cand_list)
    sample = cand_list[: args.sample_wallets]
    print(f"candidates_new={len(candidates)} sample={len(sample)}", flush=True)

    groups_all, assets_all = study.load_groups(args.catalog)
    # Restrict to top-event groups for faster reconstruction signal.
    slug_set = set(slugs)
    groups = {gid: g for gid, g in groups_all.items() if g.event_slug in slug_set}
    assets = set()
    asset_to_groups: dict[str, list[str]] = defaultdict(list)
    for gid, g in groups.items():
        assets.add(g.yes_low_asset)
        assets.add(g.no_high_asset)
        asset_to_groups[g.yes_low_asset].append(gid)
        asset_to_groups[g.no_high_asset].append(gid)
    print(f"catalog groups restricted={len(groups)} assets={len(assets)}", flush=True)

    episodes: list[dict] = []
    n_with_act = 0
    n_err = 0
    n_done = 0

    def one(w: str) -> tuple[str, list, str | None]:
        try:
            act = fetch_activity(w, max_pages=args.activity_pages)
            eps = study.reconstruct_stack_episodes(
                w,
                act,
                groups=groups,
                asset_to_groups=asset_to_groups,
                catalog_assets=assets,
                min_q=Decimal("1"),
            )
            return w, [study.asdict(e) if hasattr(study, "asdict") else e.__dict__ for e in eps], None
        except Exception as exc:  # noqa: BLE001
            return w, [], str(exc)

    # dataclass asdict is in dataclasses
    from dataclasses import asdict

    def one2(w: str) -> tuple[str, list, str | None]:
        try:
            act = fetch_activity(w, max_pages=args.activity_pages)
            eps = study.reconstruct_stack_episodes(
                w,
                act,
                groups=groups,
                asset_to_groups=asset_to_groups,
                catalog_assets=assets,
                min_q=Decimal("1"),
            )
            return w, [asdict(e) for e in eps], None
        except Exception as exc:  # noqa: BLE001
            return w, [], str(exc)

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futs = [pool.submit(one2, w) for w in sample]
        for fut in as_completed(futs):
            w, eps, err = fut.result()
            n_done += 1
            if err:
                n_err += 1
            if eps:
                n_with_act += 1
                episodes.extend(eps)
            if n_done % 25 == 0 or n_done == len(sample):
                print(
                    f"  progress {n_done}/{len(sample)} with_eps={n_with_act} "
                    f"episodes={len(episodes)} err={n_err}",
                    flush=True,
                )

    # collapse
    best: dict[tuple[str, str], float] = {}
    for e in episodes:
        k = (e["wallet"].lower(), e["event_slug"])
        q = float(e["form_q"])
        best[k] = max(best.get(k, 0.0), q)

    # baseline form_q on same top events from NegRisk seed
    base_best: dict[tuple[str, str], float] = {}
    with args.episodes.open(encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            e = json.loads(line)
            if e["event_slug"] not in slug_set:
                continue
            k = (e["wallet"].lower(), e["event_slug"])
            q = float(e["form_q"])
            base_best[k] = max(base_best.get(k, 0.0), q)

    out = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "top_events": slugs,
        "known_seed_wallets": len(known),
        "holder_candidates_new": len(candidates),
        "sample_size": len(sample),
        "sample_with_stackable_episodes": n_with_act,
        "sample_errors": n_err,
        "sample_collapsed_sets": len(best),
        "sample_collapsed_form_q": sum(best.values()),
        "sample_wallets_with_sets": len({w for w, _ in best}),
        "baseline_top_events_collapsed_sets": len(base_best),
        "baseline_top_events_form_q": sum(base_best.values()),
        "baseline_top_events_wallets": len({w for w, _ in base_best}),
        "implied_extrapolation_if_uniform": (
            (sum(best.values()) / len(sample) * len(candidates))
            if sample and candidates
            else None
        ),
        "caveat": (
            "Sampled current holders not in NegRisk-seeded stackable set; "
            "activity pages capped; catalog restricted to top events. "
            "Extrapolation assumes uniform hit-rate — rough order-of-magnitude only."
        ),
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
    # also write episodes for inspection
    ep_path = args.output.with_name(args.output.stem + "-episodes.jsonl")
    with ep_path.open("w", encoding="utf-8") as fh:
        for e in episodes:
            fh.write(json.dumps(e, default=str) + "\n")
    print(json.dumps({**out, "episodes_path": str(ep_path)}, indent=2, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
