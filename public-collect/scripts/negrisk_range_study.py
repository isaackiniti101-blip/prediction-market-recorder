#!/usr/bin/env python3
"""NegRisk contiguous *range* (strip) positions from wallet /activity.

Unlike the full all-YES bag study, this treats a **contiguous block** of YES
legs within an event as a range position:

  q = min(YES sizes on legs [i..j]),  j >= i, each size > 0, n_legs >= min_legs

Payoff is directional (wins if the resolved outcome falls in the strip), not a
guaranteed $1 floor unless the strip covers every outcome (full bag).

Primary headline metrics use **ordered-axis** events (threshold / count / month
buckets) and **partial** strips (not full cover). Catalog-order strips on all
events are retained as a sensitivity slice.

Reuses the full-poly-persist activity corpus + event_specs catalog.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import re
import sys
import time
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any


THRESHOLD_RE = re.compile(
    r"\bbetween\b|\bless than\b|\bmore than\b|\bat least\b|\bat most\b|"
    r"\bno more than\b|\bno less than\b|\bor more\b|\bor less\b|"
    r"\bor higher\b|\bor lower\b|\bexactly\b|"
    r"\bunder\s+\$?\d|\bover\s+\$?\d|\babove\s+\$?\d|\bbelow\s+\$?\d|"
    r"[<>≤≥]",
    re.I,
)
MONTH_TOKEN_RE = re.compile(
    r"\b(january|february|march|april|may|june|july|august|september|"
    r"october|november|december)\b",
    re.I,
)
YEAR_RE = re.compile(r"\b20\d{2}\b")


def _load_temporal():
    path = Path(__file__).resolve().parent / "negrisk_temporal_study.py"
    spec = importlib.util.spec_from_file_location("negrisk_temporal_study", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


def classify_axis(market_titles: list[str] | tuple[str, ...]) -> str:
    """Return threshold | count | month | unordered for outcome axis semantics."""
    titles = [str(t or "") for t in market_titles]
    n = len(titles)
    if n < 3:
        return "unordered"

    # Month *outcomes* (Jan..Dec as the axis). Reject calendar dates like "December 31".
    month_labels: list[str | None] = []
    for t in titles:
        low = t.lower()
        if re.search(
            r"(january|february|march|april|may|june|july|august|september|"
            r"october|november|december)\s+\d{1,2}\b",
            low,
        ):
            month_labels.append(None)
            continue
        m = MONTH_TOKEN_RE.search(t)
        month_labels.append(m.group(1).lower() if m else None)
    month_present = [m for m in month_labels if m]
    if len(month_present) >= max(6, int(0.7 * n)) and len(set(month_present)) >= 6:
        return "month"

    thr = sum(1 for t in titles if THRESHOLD_RE.search(t))
    if thr >= max(2, int(0.5 * n)):
        return "threshold"

    # Count / "how many" style: primary non-year integers roughly sorted.
    primaries: list[int | None] = []
    for t in titles:
        cleaned = YEAR_RE.sub(" ", t)
        if re.search(r"\bwill no\b|\bno\b.+\bhappen\b|\bnone\b|\bzero\b", cleaned, re.I):
            primaries.append(0)
            continue
        nums = [int(x) for x in re.findall(r"\b(\d+)\b", cleaned)]
        # Drop huge unrelated numbers (market caps etc.)
        nums = [x for x in nums if x <= 10_000]
        primaries.append(nums[0] if nums else None)
    present = [x for x in primaries if x is not None]
    if len(present) >= max(3, int(0.75 * n)):
        if present == sorted(present) or present == sorted(present, reverse=True):
            # Reject year-like axes already stripped; also reject flat identical.
            if len(set(present)) >= 3 and max(present) - min(present) <= 5000:
                return "count"
    return "unordered"


@dataclass
class RangeEpisode:
    wallet: str
    event_slug: str
    event_title: str
    start_idx: int
    end_idx: int
    n_legs: int
    n_outcomes: int
    coverage: float
    form_ts: int
    end_ts: int | None
    end_reason: str
    form_q: str
    peak_q: str
    event_end: str | None
    censored: bool
    is_full_bag: bool
    axis_kind: str
    start_title: str
    end_title: str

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


def maximal_ranges(
    sizes: list[Decimal], *, min_q: Decimal, min_legs: int
) -> list[tuple[int, int, Decimal]]:
    """Maximal contiguous [i, j] inclusive with every leg > 0 and q=min >= min_q."""
    n = len(sizes)
    out: list[tuple[int, int, Decimal]] = []
    i = 0
    while i < n:
        if sizes[i] <= 0:
            i += 1
            continue
        j = i
        q = sizes[i]
        while j + 1 < n and sizes[j + 1] > 0:
            j += 1
            if sizes[j] < q:
                q = sizes[j]
        if (j - i + 1) >= min_legs and q >= min_q:
            out.append((i, j, q))
        i = j + 1
    return out


def load_range_catalog(
    config_path: Path,
) -> tuple[dict[str, Any], dict[str, list[str]], dict[str, str], dict[str, tuple[str, ...]]]:
    mod = _load_temporal()
    events, asset_to_events = mod.load_catalog(config_path)
    cfg = json.loads(config_path.read_text(encoding="utf-8"))
    if isinstance(cfg.get("config"), dict) and "event_specs" not in cfg:
        cfg = cfg["config"]
    axis_by_slug: dict[str, str] = {}
    titles_by_slug: dict[str, tuple[str, ...]] = {}
    for row in cfg.get("event_specs") or []:
        slug = str(row.get("event_slug") or "")
        if not slug:
            continue
        titles = tuple(str(t) for t in (row.get("market_titles") or []))
        titles_by_slug[slug] = titles
        axis_by_slug[slug] = classify_axis(titles)
    for slug in events:
        axis_by_slug.setdefault(slug, "unordered")
        titles_by_slug.setdefault(slug, tuple())
    return events, asset_to_events, axis_by_slug, titles_by_slug


def reconstruct_range_episodes(
    wallet: str,
    activity: list[dict[str, Any]],
    *,
    events: dict[str, Any],
    asset_to_events: dict[str, list[str]],
    axis_by_slug: dict[str, str],
    titles_by_slug: dict[str, tuple[str, ...]],
    min_q: Decimal = Decimal("1"),
    min_legs: int = 2,
    catalog_assets: set[str] | None = None,
) -> list[RangeEpisode]:
    mod = _load_temporal()
    if not activity:
        return []
    relevant = []
    for row in activity:
        typ = str(row.get("type") or "")
        if typ not in {"TRADE", "REDEEM", "CONVERSION"}:
            continue
        asset = str(row.get("asset") or "")
        if not asset or asset not in asset_to_events:
            continue
        if catalog_assets is not None and asset not in catalog_assets:
            continue
        relevant.append(row)
    if not relevant:
        return []
    relevant.sort(
        key=lambda r: (int(r.get("timestamp") or 0), str(r.get("transactionHash") or ""))
    )

    balances: dict[str, list[Decimal]] = {}
    asset_index: dict[str, dict[str, int]] = {}
    for slug, spec in events.items():
        balances[slug] = [Decimal(0) for _ in spec.yes_assets]
        asset_index[slug] = {a: i for i, a in enumerate(spec.yes_assets)}

    open_state: dict[tuple[str, int, int], dict[str, Any]] = {}
    episodes: list[RangeEpisode] = []

    def emit(slug: str, a: int, b: int, st: dict[str, Any], end_ts: int | None, reason: str) -> None:
        spec = events[slug]
        n_legs = b - a + 1
        titles = titles_by_slug.get(slug) or tuple()
        episodes.append(
            RangeEpisode(
                wallet=wallet,
                event_slug=slug,
                event_title=spec.title,
                start_idx=a,
                end_idx=b,
                n_legs=n_legs,
                n_outcomes=spec.n,
                coverage=n_legs / spec.n if spec.n else 0.0,
                form_ts=int(st["form_ts"]),
                end_ts=end_ts,
                end_reason=reason,
                form_q=str(st["form_q"]),
                peak_q=str(st["peak_q"]),
                event_end=spec.end_date,
                censored=end_ts is None,
                is_full_bag=(n_legs == spec.n),
                axis_kind=axis_by_slug.get(slug, "unordered"),
                start_title=titles[a] if a < len(titles) else "",
                end_title=titles[b] if b < len(titles) else "",
            )
        )

    def sync_slug(slug: str, ts: int, reason: str) -> None:
        ranges = maximal_ranges(balances[slug], min_q=min_q, min_legs=min_legs)
        present = {(slug, a, b): q for a, b, q in ranges}
        for key in list(open_state):
            if key[0] != slug:
                continue
            if key not in present:
                st = open_state.pop(key)
                _, a, b = key
                emit(slug, a, b, st, ts, reason)
        for (s, a, b), q in present.items():
            key = (s, a, b)
            if key not in open_state:
                open_state[key] = {"form_ts": ts, "form_q": q, "peak_q": q}
            else:
                open_state[key]["peak_q"] = max(open_state[key]["peak_q"], q)

    for row in relevant:
        ts = int(row.get("timestamp") or 0)
        typ = str(row.get("type") or "")
        asset = str(row.get("asset") or "")
        side = str(row.get("side") or "").upper()
        size = mod._dec(row.get("size"))
        for slug in asset_to_events.get(asset) or []:
            idx = asset_index[slug].get(asset)
            if idx is None:
                continue
            if typ == "REDEEM":
                balances[slug][idx] = Decimal(0)
                sync_slug(slug, ts, "redeem")
                continue
            if typ in {"TRADE", "CONVERSION"}:
                if side == "BUY":
                    balances[slug][idx] += size
                    sync_slug(slug, ts, "buy")
                elif side == "SELL":
                    balances[slug][idx] -= size
                    if balances[slug][idx] < 0:
                        balances[slug][idx] = Decimal(0)
                    sync_slug(slug, ts, "sell")

    for key, st in list(open_state.items()):
        slug, a, b = key
        emit(slug, a, b, st, None, "still_open_at_history_end")
    return episodes


def _slice_summary(episodes: list[RangeEpisode], *, asof: int, mod: Any) -> dict[str, Any]:
    horizons = [0, 0.25, 1, 3, 7, 14, 30, 60, 90]
    y2026 = [
        e
        for e in episodes
        if e.form_ts > 0
        and datetime.fromtimestamp(e.form_ts, tz=timezone.utc).year == 2026
    ]
    surv = mod.survival_curves(episodes, horizons_days=horizons, asof_ts=asof)
    # Horizon-conditioned S(d): only episodes with event runway >= d when known.
    # Without reliable event_end parse for all, use hold+censored proxy via survival only.
    cov = Counter()
    for e in episodes:
        if e.is_full_bag:
            cov["full"] += 1
        elif e.n_legs == 2:
            cov["2"] += 1
        elif e.n_legs <= 5:
            cov["3-5"] += 1
        elif e.n_legs <= 10:
            cov["6-10"] += 1
        else:
            cov["11+"] += 1
    return {
        "episodes": len(episodes),
        "wallets": len({e.wallet for e in episodes}),
        "form_q_sum": sum(e.form_q_f for e in episodes),
        "peak_q_sum": sum(e.peak_q_f for e in episodes),
        "coverage_buckets": dict(cov),
        "survival": surv,
        "y2026": {
            "episodes": len(y2026),
            "wallets": len({e.wallet for e in y2026}),
            "form_q_sum": sum(e.form_q_f for e in y2026),
            "peak_q_sum": sum(e.peak_q_f for e in y2026),
            "survival": mod.survival_curves(y2026, horizons_days=horizons, asof_ts=asof),
        },
    }


def main() -> int:
    mod = _load_temporal()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--config", type=Path, default=Path("data/full-bags-persist-config.json"))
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
    ap.add_argument("--min-legs", type=int, default=2)
    ap.add_argument("--shard-index", type=int, default=-1)
    ap.add_argument("--max-parts", type=int, default=0)
    ap.add_argument("--progress-every", type=int, default=2000)
    args = ap.parse_args()

    out_dir = args.output_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    min_q = Decimal(str(args.min_q))

    print(f"loading catalog {args.config}", flush=True)
    events, asset_to_events, axis_by_slug, titles_by_slug = load_range_catalog(args.config)
    catalog_assets = set(asset_to_events)
    axis_counts = Counter(axis_by_slug[s] for s in events)
    print(
        f"catalog events={len(events)} assets={len(catalog_assets)} axis={dict(axis_counts)}",
        flush=True,
    )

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
    episodes: list[RangeEpisode] = []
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
                    eps = reconstruct_range_episodes(
                        str(rec.get("wallet") or ""),
                        acts,
                        events=events,
                        asset_to_events=asset_to_events,
                        axis_by_slug=axis_by_slug,
                        titles_by_slug=titles_by_slug,
                        min_q=min_q,
                        min_legs=args.min_legs,
                        catalog_assets=catalog_assets,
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

    ordered_partial = [
        e
        for e in episodes
        if (not e.is_full_bag) and e.axis_kind in {"threshold", "count", "month"}
    ]
    all_partial = [e for e in episodes if not e.is_full_bag]
    full = [e for e in episodes if e.is_full_bag]

    summary = {
        "study": "negrisk_range_strips",
        "min_q": float(min_q),
        "min_legs": args.min_legs,
        "catalog_events": len(events),
        "catalog_axis": dict(axis_counts),
        "wallets_scanned": n_wallets,
        "episodes_all": len(episodes),
        "primary_ordered_partial": _slice_summary(ordered_partial, asof=asof, mod=mod),
        "all_partial_catalog_order": _slice_summary(all_partial, asof=asof, mod=mod),
        "full_bag_subset": _slice_summary(full, asof=asof, mod=mod),
        "elapsed_s": round(time.time() - t0, 2),
        "notes": [
            "Range = maximal contiguous YES legs; q=min(sizes); directional unless full cover.",
            "Primary slice: ordered-axis events (threshold/count/month) and partial strips only.",
            "all_partial_catalog_order includes contiguous strips on unordered events (weak semantics).",
            "Full-bag subset should roughly align with the all-YES bag study.",
        ],
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary, indent=2), flush=True)
    print(f"wrote {out_dir}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
