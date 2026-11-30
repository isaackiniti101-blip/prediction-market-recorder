#!/usr/bin/env python3
"""Floor-bearing stackables (Tier A2) from wallet /activity.

Group: YES(above L) + NO(above U), L < U.
Episode when both legs held with q = min(sizes). Floor units = q; max = 2q.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import sys
import time
from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any


def _load_temporal():
    path = Path(__file__).resolve().parent / "negrisk_temporal_study.py"
    spec = importlib.util.spec_from_file_location("negrisk_temporal_study", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


@dataclass
class StackGroup:
    group_id: str
    kind: str
    event_slug: str
    event_title: str
    end_date: str | None
    low_threshold: float
    high_threshold: float
    yes_low_asset: str
    no_high_asset: str


@dataclass
class StackEpisode:
    wallet: str
    group_id: str
    event_slug: str
    event_title: str
    low_threshold: float
    high_threshold: float
    form_ts: int
    end_ts: int | None
    end_reason: str
    form_q: str
    peak_q: str
    event_end: str | None
    censored: bool
    floor_units: int = 1
    max_units: int = 2

    @property
    def form_q_f(self) -> float:
        return float(self.form_q)

    @property
    def peak_q_f(self) -> float:
        return float(self.peak_q)

    def hold_days(self, *, asof_ts: int | None = None) -> float | None:
        end = self.end_ts if self.end_ts is not None else asof_ts
        if end is None or self.form_ts <= 0:
            return None
        return max(0.0, (end - self.form_ts) / 86400.0)


# Leg roles that name the low-bound (first) and high-bound (second) leg across
# every catalog kind. A1/A3/B1/C2 reuse the same two-asset balance check as A2.
# For B1 deadline bands the earlier deadline (no_by_early, L) is the low bound
# and the later deadline (yes_by_late, U) is the high bound.
# For C2 double chance the two legs are the NO tokens of the two win markets
# (no_win_low / no_win_high); they overlap on the draw outcome and have no
# natural low/high ordering, so the labels are positional only.
LOW_ROLES = ("yes_above_low", "yes_over_low", "no_by_early", "no_win_low")
HIGH_ROLES = (
    "no_above_high",
    "yes_below_high",
    "yes_under_high",
    "yes_by_late",
    "no_win_high",
)


def _pick_legs(row: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    legs = row.get("legs") or []
    by_role = {str(leg.get("role") or ""): leg for leg in legs}
    low = next((by_role[r] for r in LOW_ROLES if r in by_role), None)
    high = next((by_role[r] for r in HIGH_ROLES if r in by_role), None)
    # Fall back to positional order [low_leg, high_leg] for unknown roles.
    if low is None and len(legs) >= 1:
        low = legs[0]
    if high is None and len(legs) >= 2:
        high = legs[1]
    return low or {}, high or {}


def load_groups(path: Path) -> tuple[dict[str, StackGroup], set[str]]:
    raw = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(raw.get("config"), dict) and "groups" not in raw:
        raw = raw["config"]
    groups: dict[str, StackGroup] = {}
    assets: set[str] = set()
    for row in raw.get("groups") or []:
        low, high = _pick_legs(row)
        ya, na = str(low.get("asset") or ""), str(high.get("asset") or "")
        if not ya or not na:
            continue
        gid = str(row["group_id"])
        groups[gid] = StackGroup(
            group_id=gid,
            kind=str(row.get("kind") or "A2"),
            event_slug=str(row.get("event_slug") or ""),
            event_title=str(row.get("event_title") or ""),
            end_date=row.get("end_date"),
            low_threshold=float(row["low_threshold"]),
            high_threshold=float(row["high_threshold"]),
            yes_low_asset=ya,
            no_high_asset=na,
        )
        assets.add(ya)
        assets.add(na)
    return groups, assets


def reconstruct_stack_episodes(
    wallet: str,
    activity: list[dict[str, Any]],
    *,
    groups: dict[str, StackGroup],
    asset_to_groups: dict[str, list[str]],
    catalog_assets: set[str],
    min_q: Decimal = Decimal("1"),
) -> list[StackEpisode]:
    mod = _load_temporal()
    if not activity:
        return []
    relevant = []
    for row in activity:
        typ = str(row.get("type") or "")
        if typ not in {"TRADE", "REDEEM", "CONVERSION"}:
            continue
        asset = str(row.get("asset") or "")
        if asset not in catalog_assets:
            continue
        relevant.append(row)
    if not relevant:
        return []
    relevant.sort(
        key=lambda r: (int(r.get("timestamp") or 0), str(r.get("transactionHash") or ""))
    )

    bal: dict[str, Decimal] = defaultdict(lambda: Decimal(0))
    open_state: dict[str, dict[str, Any]] = {}
    episodes: list[StackEpisode] = []

    def q_of(gid: str) -> Decimal:
        g = groups[gid]
        a = bal[g.yes_low_asset]
        b = bal[g.no_high_asset]
        if a <= 0 or b <= 0:
            return Decimal(0)
        q = min(a, b)
        return q if q >= min_q else Decimal(0)

    def sync(gid: str, ts: int, reason: str) -> None:
        q = q_of(gid)
        prev = open_state.get(gid)
        g = groups[gid]
        if prev is None and q > 0:
            open_state[gid] = {"form_ts": ts, "form_q": q, "peak_q": q}
        elif prev is not None and q > 0:
            prev["peak_q"] = max(prev["peak_q"], q)
        elif prev is not None and q <= 0:
            episodes.append(
                StackEpisode(
                    wallet=wallet,
                    group_id=gid,
                    event_slug=g.event_slug,
                    event_title=g.event_title,
                    low_threshold=g.low_threshold,
                    high_threshold=g.high_threshold,
                    form_ts=int(prev["form_ts"]),
                    end_ts=ts,
                    end_reason=reason,
                    form_q=str(prev["form_q"]),
                    peak_q=str(prev["peak_q"]),
                    event_end=g.end_date,
                    censored=False,
                )
            )
            del open_state[gid]

    touched: set[str] = set()
    for row in relevant:
        ts = int(row.get("timestamp") or 0)
        typ = str(row.get("type") or "")
        asset = str(row.get("asset") or "")
        side = str(row.get("side") or "").upper()
        size = mod._dec(row.get("size"))
        if typ == "REDEEM":
            bal[asset] = Decimal(0)
        elif typ in {"TRADE", "CONVERSION"}:
            if side == "BUY":
                bal[asset] += size
            elif side == "SELL":
                bal[asset] -= size
                if bal[asset] < 0:
                    bal[asset] = Decimal(0)
        for gid in asset_to_groups.get(asset) or []:
            touched.add(gid)
        # sync only groups involving this asset
        for gid in asset_to_groups.get(asset) or []:
            reason = "redeem" if typ == "REDEEM" else ("sell" if side == "SELL" else "buy")
            sync(gid, ts, reason)

    for gid, st in list(open_state.items()):
        g = groups[gid]
        episodes.append(
            StackEpisode(
                wallet=wallet,
                group_id=gid,
                event_slug=g.event_slug,
                event_title=g.event_title,
                low_threshold=g.low_threshold,
                high_threshold=g.high_threshold,
                form_ts=int(st["form_ts"]),
                end_ts=None,
                end_reason="still_open_at_history_end",
                form_q=str(st["form_q"]),
                peak_q=str(st["peak_q"]),
                event_end=g.end_date,
                censored=True,
            )
        )
    return episodes


def summarize(episodes: list[StackEpisode], *, asof: int, mod: Any) -> dict[str, Any]:
    horizons = [0, 0.25, 1, 3, 7, 14, 30, 60, 90]
    fracs = [0.0, 0.1, 0.25, 0.5, 0.75, 0.9, 1.0]
    # collapse: best form_q per (wallet, event)
    best: dict[tuple[str, str], float] = {}
    for e in episodes:
        key = (e.wallet, e.event_slug)
        best[key] = max(best.get(key, 0.0), e.form_q_f)
    y2026 = [
        e
        for e in episodes
        if e.form_ts > 0
        and datetime.fromtimestamp(e.form_ts, tz=timezone.utc).year == 2026
    ]
    return {
        "episodes_pair_level": len(episodes),
        "wallets_with_stackable": len({e.wallet for e in episodes}),
        "events_with_held_sets": len({e.event_slug for e in episodes}),
        "form_q_sum_pair_level": sum(e.form_q_f for e in episodes),
        "peak_q_sum_pair_level": sum(e.peak_q_f for e in episodes),
        "collapsed_wallet_event_sets": len(best),
        "collapsed_form_q_sum": sum(best.values()),
        "y2026": {
            "episodes_pair_level": len(y2026),
            "wallets": len({e.wallet for e in y2026}),
            "form_q_sum_pair_level": sum(e.form_q_f for e in y2026),
            "collapsed_wallet_event_sets": len(
                {(e.wallet, e.event_slug) for e in y2026}
            ),
        },
        "survival": mod.survival_curves(episodes, horizons_days=horizons, asof_ts=asof),
        "survival_vs_expiry_fraction": mod.survival_vs_expiry_fraction(
            episodes, fractions=fracs, asof_ts=asof
        ),
        "notes": [
            "Pair-level sums can double-count nested ranges on the same ladder.",
            "Prefer collapsed_wallet_event_sets / collapsed_form_q_sum for unique held sets.",
            "q = min(YES above L, NO above U); floor units = q, upside headroom = q.",
        ],
    }


def main() -> int:
    mod = _load_temporal()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--catalog", type=Path, required=True)
    ap.add_argument("--input-dir", type=Path, default=Path("data/full-poly-persist"))
    ap.add_argument("--source", choices=("local", "blob", "auto"), default="local")
    ap.add_argument(
        "--blob-base",
        default="https://STORAGE_ACCOUNT.blob.core.windows.net/CONTAINER",
    )
    ap.add_argument("--blob-prefix", default="results/full-poly-persist")
    ap.add_argument(
        "--blob-sas-file",
        type=Path,
        default=Path("data/full-poly-persist-offload-sas.txt"),
    )
    ap.add_argument("--output-dir", type=Path, required=True)
    ap.add_argument("--min-q", type=float, default=1.0)
    ap.add_argument("--shard-index", type=int, default=-1)
    ap.add_argument("--max-parts", type=int, default=0)
    ap.add_argument("--progress-every", type=int, default=2000)
    args = ap.parse_args()

    out_dir = args.output_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    min_q = Decimal(str(args.min_q))

    print(f"loading catalog {args.catalog}", flush=True)
    groups, catalog_assets = load_groups(args.catalog)
    asset_to_groups: dict[str, list[str]] = defaultdict(list)
    for gid, g in groups.items():
        asset_to_groups[g.yes_low_asset].append(gid)
        asset_to_groups[g.no_high_asset].append(gid)
    print(f"groups={len(groups)} assets={len(catalog_assets)}", flush=True)

    work: list[tuple[str, Path | None, str | None]] = []
    if args.source in {"local", "auto"} and args.input_dir.exists():
        for p in mod.iter_local_parts(args.input_dir):
            work.append((p.name, p, None))
    if args.source == "blob" or (args.source == "auto" and not work):
        sas = args.blob_sas_file.read_text(encoding="utf-8").strip().lstrip("?")
        for name, _sz in mod.list_blob_gz(
            base=args.blob_base, prefix=args.blob_prefix, sas=sas
        ):
            bn = Path(name).name
            url = f"{args.blob_base.rstrip('/')}/{name}?{sas}"
            work.append((bn, None, url))

    if args.shard_index is not None and args.shard_index >= 0:
        prefix = f"shard-{args.shard_index:03d}-"
        work = [w for w in work if w[0].startswith(prefix)]
        print(f"shard_filter index={args.shard_index} parts={len(work)}", flush=True)
    if args.max_parts:
        work = work[: args.max_parts]

    cache = out_dir / "_part_cache"
    cache.mkdir(exist_ok=True)
    episodes: list[StackEpisode] = []
    n_wallets = 0
    ep_path = out_dir / "episodes.jsonl"
    t0 = time.time()
    with ep_path.open("w", encoding="utf-8") as ep_out:
        for wi, (part_id, path, url) in enumerate(work, 1):
            local = path
            try:
                if local is None:
                    assert url is not None
                    local = cache / part_id
                    if not local.exists() or local.stat().st_size == 0:
                        mod.download_blob_with_retries(url, local, attempts=6)
                fh = mod.open_record_stream(local)
            except Exception as exc:  # noqa: BLE001
                print(f"part_fail {part_id}: {exc}", flush=True)
                continue
            with fh:
                for line in fh:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    n_wallets += 1
                    acts = rec.get("activity")
                    if not isinstance(acts, list) or not acts:
                        continue
                    eps = reconstruct_stack_episodes(
                        str(rec.get("wallet") or ""),
                        acts,
                        groups=groups,
                        asset_to_groups=asset_to_groups,
                        catalog_assets=catalog_assets,
                        min_q=min_q,
                    )
                    for ep in eps:
                        episodes.append(ep)
                        ep_out.write(json.dumps(asdict(ep), separators=(",", ":")) + "\n")
                    if n_wallets % args.progress_every == 0:
                        print(
                            f"progress wallets={n_wallets} episodes={len(episodes)} "
                            f"parts={wi}/{len(work)}",
                            flush=True,
                        )
            if path is None:
                try:
                    (cache / part_id).unlink(missing_ok=True)
                except OSError:
                    pass
            if wi % 25 == 0 or wi == len(work):
                print(
                    f"parts_done={wi}/{len(work)} wallets={n_wallets} episodes={len(episodes)}",
                    flush=True,
                )

    asof = int(time.time())
    if episodes:
        asof = max(
            [e.end_ts for e in episodes if e.end_ts]
            + [e.form_ts for e in episodes]
            + [asof]
        )
    kind_counts: dict[str, int] = {}
    for g in groups.values():
        kind_counts[g.kind] = kind_counts.get(g.kind, 0) + 1
    summary = {
        "study": "stackables_floor_cover_v2",
        "kinds": kind_counts,
        "min_q": float(min_q),
        "catalog_groups": len(groups),
        "wallets_scanned": n_wallets,
        "elapsed_s": round(time.time() - t0, 2),
        **summarize(episodes, asof=asof, mod=mod),
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary, indent=2), flush=True)
    print(f"wrote {out_dir}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
