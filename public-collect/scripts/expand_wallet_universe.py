#!/usr/bin/env python3
"""Expand Polymarket wallet universe via /holders, keyset markets, and BFS snowball.

BFS mode: seed wallets → /activity|/positions → conditionIds → /holders → more wallets.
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
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from threading import Lock

UA = "emmett-public-collect/expand-wallets/0.4"
GAMMA = "https://gamma-api.polymarket.com"
DATA = "https://data-api.polymarket.com"


def http_get(url: str, params: dict | None = None, timeout: float = 30.0) -> object:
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


def extract_holders(payload: object, limit: int) -> list[str]:
    wallets: list[str] = []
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
                        wallets.append(str(w).lower())
            continue
        w = row.get("proxyWallet") or row.get("user") or row.get("address") or row.get("wallet")
        if w:
            wallets.append(str(w).lower())
    seen: set[str] = set()
    out: list[str] = []
    for w in wallets:
        if w not in seen:
            seen.add(w)
            out.append(w)
            if len(out) >= limit:
                break
    return out


def page_markets_keyset(*, closed: bool, max_markets: int) -> list[str]:
    """Deep market listing via /markets/keyset (offset caps ~2100)."""
    conds: list[str] = []
    seen: set[str] = set()
    cursor: str | None = None
    pages = 0
    while len(conds) < max_markets:
        params: dict = {"limit": 100, "closed": str(closed).lower()}
        if cursor:
            params["after_cursor"] = cursor
        data = http_get(f"{GAMMA}/markets/keyset", params)
        if not isinstance(data, dict):
            break
        markets = data.get("markets") or []
        if not isinstance(markets, list) or not markets:
            break
        for m in markets:
            if not isinstance(m, dict):
                continue
            cid = str(m.get("conditionId") or "")
            if cid and cid not in seen:
                seen.add(cid)
                conds.append(cid)
                if len(conds) >= max_markets:
                    break
        nxt = data.get("next_cursor")
        pages += 1
        if pages % 20 == 0:
            print(
                f"keyset closed={closed} pages={pages} conds={len(conds)}",
                flush=True,
            )
        if not nxt or nxt == cursor:
            break
        cursor = str(nxt)
    return conds


def page_markets_offset(*, closed: bool, max_markets: int) -> list[str]:
    """Shallow listing (offset < ~2100) — useful fallback."""
    conds: list[str] = []
    seen: set[str] = set()
    offset = 0
    while len(conds) < max_markets and offset < 2000:
        try:
            batch = http_get(
                f"{GAMMA}/markets",
                {
                    "limit": 100,
                    "offset": offset,
                    "closed": str(closed).lower(),
                    "order": "volume24hr",
                    "ascending": "false",
                },
            )
        except urllib.error.HTTPError as exc:
            if exc.code == 422:
                break
            raise
        if not isinstance(batch, list) or not batch:
            break
        for row in batch:
            if isinstance(row, dict):
                cid = str(row.get("conditionId") or "")
                if cid and cid not in seen:
                    seen.add(cid)
                    conds.append(cid)
        if len(batch) < 100:
            break
        offset += len(batch)
    return conds


def load_seed(path: Path) -> set[str]:
    wallets: set[str] = set()
    if not path.exists():
        return wallets
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        if line.startswith("{"):
            row = json.loads(line)
            w = str(row.get("item_id") or row.get("wallet") or "")
        else:
            w = line
        if w:
            wallets.add(w.lower())
    return wallets


def write_wallets(path: Path, wallets: set[str], target: int) -> int:
    ordered = sorted(wallets)
    if len(ordered) > target:
        ordered = ordered[:target]
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as fh:
        for w in ordered:
            fh.write(json.dumps({"item_id": w, "payload": {"wallet": w}}) + "\n")
    tmp.replace(path)
    return len(ordered)


def conditions_from_wallet(wallet: str, *, activity_pages: int, pos_pages: int) -> set[str]:
    """Pull conditionIds touched by a wallet via /activity and /positions."""
    conds: set[str] = set()
    for kind, pages, limit in (
        ("activity", activity_pages, 100),
        ("positions", pos_pages, 100),
    ):
        offset = 0
        for _ in range(max(0, pages)):
            try:
                batch = http_get(
                    f"{DATA}/{kind}",
                    {"user": wallet, "limit": limit, "offset": offset},
                )
            except Exception:
                break
            if not isinstance(batch, list) or not batch:
                break
            for row in batch:
                if not isinstance(row, dict):
                    continue
                for key in ("conditionId", "condition_id", "market"):
                    cid = row.get(key)
                    if cid and isinstance(cid, str) and cid.startswith("0x"):
                        conds.add(cid)
            if len(batch) < limit:
                break
            offset += len(batch)
    return conds


def bfs_expand(
    wallets: set[str],
    *,
    out: Path,
    target: int,
    workers: int,
    holders_per_market: int,
    bfs_rounds: int,
    bfs_seeds_per_round: int,
    activity_pages: int,
    pos_pages: int,
    checkpoint_every: int,
) -> set[str]:
    """Snowball: sample wallets → their markets → holders → more wallets."""
    visited_wallets: set[str] = set()
    visited_conds: set[str] = set()
    lock = Lock()

    for round_i in range(1, bfs_rounds + 1):
        if len(wallets) >= target:
            break
        candidates = [w for w in wallets if w not in visited_wallets]
        if not candidates:
            print(f"bfs round={round_i} no unvisited seeds", flush=True)
            break
        random.shuffle(candidates)
        seeds = candidates[:bfs_seeds_per_round]
        print(
            f"bfs round={round_i} seeds={len(seeds)} wallets={len(wallets)}",
            flush=True,
        )

        new_conds: set[str] = set()

        def one_wallet(w: str) -> set[str]:
            return conditions_from_wallet(
                w, activity_pages=activity_pages, pos_pages=pos_pages
            )

        with ThreadPoolExecutor(max_workers=workers) as pool:
            futs = {pool.submit(one_wallet, w): w for w in seeds}
            done = 0
            for fut in as_completed(futs):
                w = futs[fut]
                visited_wallets.add(w)
                try:
                    got = fut.result()
                except Exception:
                    got = set()
                with lock:
                    for cid in got:
                        if cid not in visited_conds:
                            new_conds.add(cid)
                    done += 1
                    if done % 50 == 0:
                        print(
                            f"  wallet_scan={done}/{len(seeds)} new_conds={len(new_conds)}",
                            flush=True,
                        )

        fresh = [c for c in new_conds if c not in visited_conds]
        print(f"bfs round={round_i} harvesting holders for {len(fresh)} markets…", flush=True)

        def one_cid(cid: str) -> list[str]:
            try:
                return extract_holders(
                    http_get(
                        f"{DATA}/holders",
                        {"market": cid, "limit": holders_per_market},
                    ),
                    holders_per_market,
                )
            except Exception:
                return []

        stop = False
        done_c = 0
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futs = {pool.submit(one_cid, cid): cid for cid in fresh}
            for fut in as_completed(futs):
                if stop:
                    continue
                cid = futs[fut]
                visited_conds.add(cid)
                try:
                    got = fut.result()
                except Exception:
                    got = []
                with lock:
                    before = len(wallets)
                    wallets.update(got)
                    done_c += 1
                    if done_c % 25 == 0 or len(wallets) >= target:
                        print(
                            f"  holders done={done_c}/{len(fresh)} "
                            f"unique={len(wallets)} (+{len(wallets) - before})",
                            flush=True,
                        )
                    if done_c % checkpoint_every == 0:
                        n = write_wallets(out, wallets, target)
                        print(f"  bfs checkpoint wrote {n}", flush=True)
                    if len(wallets) >= target:
                        stop = True
        n = write_wallets(out, wallets, target)
        print(f"bfs round={round_i} end wallets={n}", flush=True)
    return wallets


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--output", required=True)
    ap.add_argument("--target", type=int, default=500_000)
    ap.add_argument("--max-markets", type=int, default=50_000)
    ap.add_argument("--holders-per-market", type=int, default=1000)
    ap.add_argument("--workers", type=int, default=48)
    ap.add_argument("--seed-existing", action="append", default=[])
    ap.add_argument("--checkpoint-every", type=int, default=100)
    ap.add_argument(
        "--skip-market-holders",
        action="store_true",
        help="Skip bulk market holder harvest (BFS-only expansion)",
    )
    ap.add_argument("--bfs", action="store_true", help="Enable recursive wallet snowball")
    ap.add_argument("--bfs-rounds", type=int, default=3)
    ap.add_argument("--bfs-seeds-per-round", type=int, default=2000)
    ap.add_argument("--bfs-activity-pages", type=int, default=2)
    ap.add_argument("--bfs-position-pages", type=int, default=2)
    args = ap.parse_args()

    out = Path(args.output)
    wallets: set[str] = set()
    for seed in args.seed_existing:
        got = load_seed(Path(seed))
        wallets |= got
        print(f"seed {seed}: +{len(got)} total={len(wallets)}", flush=True)
    # Resume from partial output if present.
    if out.exists():
        got = load_seed(out)
        wallets |= got
        print(f"resume {out}: total={len(wallets)}", flush=True)

    # Quick leaderboard skim.
    for window in ("all", "month", "week", "day"):
        for offset in range(0, 3000, 50):
            try:
                batch = http_get(
                    f"{DATA}/v1/leaderboard",
                    {"window": window, "limit": 50, "offset": offset},
                )
            except Exception:
                break
            if not isinstance(batch, list) or not batch:
                break
            for row in batch:
                if isinstance(row, dict) and row.get("proxyWallet"):
                    wallets.add(str(row["proxyWallet"]).lower())
        print(f"leaderboard {window} -> {len(wallets)}", flush=True)

    if not args.skip_market_holders:
        # Market condition IDs via keyset (deep) + offset (volume-ordered shallow).
        print("listing markets…", flush=True)
        conds: list[str] = []
        seen_c: set[str] = set()
        for closed in (False, True):
            for cid in page_markets_offset(closed=closed, max_markets=args.max_markets):
                if cid not in seen_c:
                    seen_c.add(cid)
                    conds.append(cid)
            for cid in page_markets_keyset(closed=closed, max_markets=args.max_markets):
                if cid not in seen_c:
                    seen_c.add(cid)
                    conds.append(cid)
            print(f"after closed={closed} markets={len(conds)}", flush=True)

        print(f"harvesting holders for {len(conds)} markets…", flush=True)
        lock = Lock()
        done = 0
        stop = False

        def one(cid: str) -> list[str]:
            try:
                return extract_holders(
                    http_get(
                        f"{DATA}/holders", {"market": cid, "limit": args.holders_per_market}
                    ),
                    args.holders_per_market,
                )
            except Exception:
                return []

        with ThreadPoolExecutor(max_workers=args.workers) as pool:
            futs = [pool.submit(one, cid) for cid in conds]
            for fut in as_completed(futs):
                if stop:
                    continue
                got = fut.result()
                with lock:
                    wallets.update(got)
                    done += 1
                    if done % 25 == 0 or len(wallets) >= args.target:
                        print(
                            f"done={done}/{len(conds)} unique={len(wallets)}",
                            flush=True,
                        )
                    if done % args.checkpoint_every == 0:
                        n = write_wallets(out, wallets, args.target)
                        print(f"checkpoint wrote {n}", flush=True)
                    if len(wallets) >= args.target:
                        stop = True

    if args.bfs and len(wallets) < args.target:
        wallets = bfs_expand(
            wallets,
            out=out,
            target=args.target,
            workers=args.workers,
            holders_per_market=args.holders_per_market,
            bfs_rounds=args.bfs_rounds,
            bfs_seeds_per_round=args.bfs_seeds_per_round,
            activity_pages=args.bfs_activity_pages,
            pos_pages=args.bfs_position_pages,
            checkpoint_every=args.checkpoint_every,
        )

    n = write_wallets(out, wallets, args.target)
    print(f"wrote {n} -> {out}", flush=True)
    if n < args.target:
        print(f"SHORTFALL public APIs yielded {n} < {args.target}", flush=True)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
