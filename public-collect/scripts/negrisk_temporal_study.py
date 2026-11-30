#!/usr/bin/env python3
"""NegRisk all-YES bag temporal study from persisted wallet /activity.

Implements the dual-clock study in
``research/pmf/negrisk_yes_bags/STUDY_CAPITAL_HELD_VS_TIME.md``:

* Clock A — formation-relative survival ``S(d)`` and capital ``C_rel(d)``
* Clock B — calendar ``CapitalHeld(t)`` (weekly) + formation-year cohorts

Input: shard ``*.jsonl.gz`` (or ``*.jsonl``) records with compact ``activity``
arrays from the full-poly-persist fleet job. Specs from bake config
(``event_specs`` with ``yes_assets``).

This is an activity-reconstruction interim (not Rocklabs/on-chain fills).
"""

from __future__ import annotations

import argparse
import gzip
import json
import math
import re
import statistics
import sys
import time
import urllib.parse
import urllib.request
from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Iterable, Iterator


def _dec(value: Any) -> Decimal:
    if value is None:
        return Decimal(0)
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return Decimal(0)


def _ts(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


@dataclass
class EventSpec:
    slug: str
    title: str
    yes_assets: tuple[str, ...]
    end_date: str | None

    @property
    def n(self) -> int:
        return len(self.yes_assets)


@dataclass
class BagEpisode:
    wallet: str
    event_slug: str
    event_title: str
    n_outcomes: int
    form_ts: int
    end_ts: int | None
    end_reason: str
    form_q: str
    peak_q: str
    last_q: str
    event_end: str | None
    censored: bool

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


def load_catalog(config_path: Path) -> tuple[dict[str, EventSpec], dict[str, list[str]]]:
    cfg = json.loads(config_path.read_text(encoding="utf-8"))
    # Accept raw bake config or packaged job.json {"task","config":{...}}.
    if isinstance(cfg.get("config"), dict) and "event_specs" not in cfg:
        cfg = cfg["config"]
    specs_raw = cfg.get("event_specs") or []
    events: dict[str, EventSpec] = {}
    asset_to_events: dict[str, list[str]] = defaultdict(list)
    for row in specs_raw:
        yes = tuple(str(a) for a in (row.get("yes_assets") or []) if a)
        if len(yes) < 2:
            continue
        slug = str(row["event_slug"])
        spec = EventSpec(
            slug=slug,
            title=str(row.get("event_title") or slug),
            yes_assets=yes,
            end_date=row.get("end_date"),
        )
        events[slug] = spec
        for asset in yes:
            asset_to_events[asset].append(slug)
    return events, dict(asset_to_events)


def reconstruct_episodes(
    wallet: str,
    activity: list[dict[str, Any]],
    *,
    events: dict[str, EventSpec],
    asset_to_events: dict[str, list[str]],
    min_q: Decimal = Decimal("1"),
    catalog_assets: set[str] | None = None,
) -> list[BagEpisode]:
    """Replay activity chronologically; emit complete-bag open/close episodes."""
    if not activity:
        return []
    assets_filter = catalog_assets
    relevant = []
    for row in activity:
        typ = str(row.get("type") or "")
        if typ not in {"TRADE", "REDEEM", "CONVERSION"}:
            continue
        asset = str(row.get("asset") or "")
        if not asset:
            continue
        if assets_filter is not None and asset not in assets_filter:
            continue
        if asset not in asset_to_events:
            continue
        relevant.append(row)
    if not relevant:
        return []

    relevant.sort(
        key=lambda r: (
            _ts(r.get("timestamp")) or 0,
            str(r.get("transactionHash") or ""),
        )
    )

    balances: dict[str, dict[str, Decimal]] = defaultdict(lambda: defaultdict(Decimal))
    open_state: dict[str, dict[str, Any]] = {}
    episodes: list[BagEpisode] = []

    def bag_q(slug: str) -> Decimal:
        spec = events[slug]
        sizes = [balances[slug][a] for a in spec.yes_assets]
        if any(z <= 0 for z in sizes):
            return Decimal(0)
        q = min(sizes)
        return q if q >= min_q else Decimal(0)

    def update_slug(slug: str, ts: int, reason: str) -> None:
        q = bag_q(slug)
        prev = open_state.get(slug)
        if prev is None and q > 0:
            open_state[slug] = {
                "form_ts": ts,
                "form_q": q,
                "peak_q": q,
                "last_q": q,
            }
        elif prev is not None and q > 0:
            prev["peak_q"] = max(prev["peak_q"], q)
            prev["last_q"] = q
        elif prev is not None and q <= 0:
            spec = events[slug]
            episodes.append(
                BagEpisode(
                    wallet=wallet,
                    event_slug=slug,
                    event_title=spec.title,
                    n_outcomes=spec.n,
                    form_ts=int(prev["form_ts"]),
                    end_ts=ts,
                    end_reason=reason,
                    form_q=str(prev["form_q"]),
                    peak_q=str(prev["peak_q"]),
                    last_q=str(prev["last_q"]),
                    event_end=spec.end_date,
                    censored=False,
                )
            )
            del open_state[slug]

    last_ts = 0
    for row in relevant:
        ts = _ts(row.get("timestamp")) or 0
        last_ts = max(last_ts, ts)
        typ = str(row.get("type") or "")
        asset = str(row.get("asset") or "")
        side = str(row.get("side") or "").upper()
        size = _dec(row.get("size"))
        slugs = asset_to_events.get(asset) or []
        if not slugs:
            continue

        if typ == "REDEEM":
            for slug in slugs:
                bal = balances[slug][asset]
                if bal > 0:
                    balances[slug][asset] = Decimal(0)
                    update_slug(slug, ts, "redeem")
            continue

        if typ in {"TRADE", "CONVERSION"}:
            if side == "BUY":
                delta = size
                reason = "buy_complete"
            elif side == "SELL":
                delta = -size
                reason = "sell"
            else:
                continue
            for slug in slugs:
                balances[slug][asset] += delta
                if balances[slug][asset] < 0:
                    balances[slug][asset] = Decimal(0)
                update_slug(slug, ts, reason)

    for slug, prev in list(open_state.items()):
        spec = events[slug]
        episodes.append(
            BagEpisode(
                wallet=wallet,
                event_slug=slug,
                event_title=spec.title,
                n_outcomes=spec.n,
                form_ts=int(prev["form_ts"]),
                end_ts=None,
                end_reason="still_open_at_history_end",
                form_q=str(prev["form_q"]),
                peak_q=str(prev["peak_q"]),
                last_q=str(prev["last_q"]),
                event_end=spec.end_date,
                censored=True,
            )
        )
    return episodes


def iter_local_parts(input_dir: Path) -> Iterator[Path]:
    parts = sorted(input_dir.rglob("shard-*-part-*.jsonl.gz"))
    parts += sorted(input_dir.rglob("shard-*-part-*.jsonl"))
    # de-dupe by name preferring gz
    seen: set[str] = set()
    for p in parts:
        key = p.name.replace(".gz", "")
        if key in seen:
            continue
        if p.suffix == ".gz" or not (p.parent / (p.name + ".gz")).exists():
            seen.add(key)
            yield p


def list_blob_gz(*, base: str, prefix: str, sas: str) -> list[tuple[str, int]]:
    sas = sas.lstrip("?")
    prefix = prefix.strip("/")
    marker = ""
    out: list[tuple[str, int]] = []
    while True:
        url = (
            f"{base}?restype=container&comp=list&prefix={urllib.parse.quote(prefix + '/')}"
            f"&maxresults=5000&{sas}"
        )
        if marker:
            url += f"&marker={urllib.parse.quote(marker)}"
        xml = urllib.request.urlopen(url, timeout=120).read().decode()
        for m in re.finditer(
            r"<Name>([^<]+)</Name>.*?<Content-Length>(\d+)</Content-Length>",
            xml,
            re.S,
        ):
            name, sz = m.group(1), int(m.group(2))
            if name.endswith(".jsonl.gz") and "-part-" in name:
                out.append((name, sz))
        m = re.search(r"<NextMarker>([^<]*)</NextMarker>", xml)
        marker = m.group(1) if m and m.group(1) else ""
        if not marker:
            break
    return out


def open_record_stream(path: Path) -> Any:
    if path.name.endswith(".gz"):
        return gzip.open(path, "rt", encoding="utf-8")
    return path.open("rt", encoding="utf-8")


def download_blob_with_retries(
    url: str,
    dest: Path,
    *,
    attempts: int = 6,
    timeout_s: int = 900,
) -> None:
    """Download a blob to ``dest`` with retries (avoids mid-stream gzip aborts)."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".tmp")
    last_exc: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            if tmp.exists():
                tmp.unlink()
            req = urllib.request.Request(url, method="GET")
            with urllib.request.urlopen(req, timeout=timeout_s) as resp, tmp.open("wb") as out:
                while True:
                    chunk = resp.read(8 * 1024 * 1024)
                    if not chunk:
                        break
                    out.write(chunk)
            tmp.replace(dest)
            return
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            print(f"download_retry {attempt}/{attempts} {dest.name}: {exc}", flush=True)
            time.sleep(min(60.0, 2.0**attempt))
            try:
                tmp.unlink(missing_ok=True)
            except OSError:
                pass
    raise RuntimeError(f"download failed after {attempts} attempts: {dest.name}: {last_exc}")


def load_episodes_jsonl(path: Path) -> list[BagEpisode]:
    out: list[BagEpisode] = []
    if not path.exists():
        return out
    with path.open("rt", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            row = json.loads(line)
            out.append(BagEpisode(**row))
    return out


def _pct(xs: list[float], p: float) -> float | None:
    if not xs:
        return None
    return xs[min(len(xs) - 1, int(len(xs) * p))]


def parse_event_end_ts(event_end: str | None) -> int | None:
    """Parse Gamma-style end_date to unix seconds (UTC)."""
    if not event_end:
        return None
    text = str(event_end).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        when = datetime.fromisoformat(text)
    except ValueError:
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return int(when.timestamp())


def survival_curves(
    episodes: list[BagEpisode],
    *,
    horizons_days: list[float],
    asof_ts: int,
) -> dict[str, Any]:
    if not episodes:
        return {"n": 0, "horizons": []}
    ages = []
    qs = []
    for ep in episodes:
        d = ep.hold_days(asof_ts=asof_ts)
        if d is None:
            continue
        ages.append(d)
        qs.append(ep.peak_q_f)
    rows = []
    n = len(ages)
    for h in horizons_days:
        alive = [(a, q) for a, q in zip(ages, qs) if a >= h]
        rows.append(
            {
                "d_days": h,
                "S": len(alive) / n if n else 0.0,
                "C_rel_peak_q": sum(q for _, q in alive),
                "n_alive": len(alive),
            }
        )
    closed = [ep.hold_days(asof_ts=asof_ts) for ep in episodes if not ep.censored]
    closed = [d for d in closed if d is not None]
    closed.sort()

    return {
        "n_episodes": n,
        "n_closed": len(closed),
        "n_censored": sum(1 for ep in episodes if ep.censored),
        "hold_days_closed": {
            "min": closed[0] if closed else None,
            "p50": _pct(closed, 0.5),
            "p90": _pct(closed, 0.9),
            "max": closed[-1] if closed else None,
            "mean": statistics.mean(closed) if closed else None,
        },
        "horizons": rows,
    }


def survival_vs_expiry_fraction(
    episodes: list[BagEpisode],
    *,
    fractions: list[float],
    asof_ts: int,
) -> dict[str, Any]:
    """Survival vs share of formation→expiry time elapsed.

    For each bag with ``event_end > form_ts``:

    - ``T_rem`` = days from formation to listed event end
    - ``f`` = hold_days / T_rem  (can exceed 1 if held past listed end)
    - ``S_exp(p)`` = share with ``f >= p`` (same censoring convention as ``S(d)``)

    Absolute-day ``S(d)`` confounds short- vs long-horizon events; this normalizes
    by runway at take-up.
    """
    if not episodes:
        return {"n_eligible": 0, "horizons": []}

    fracs: list[float] = []
    qs: list[float] = []
    form_qs: list[float] = []
    runways: list[float] = []
    n_missing_end = 0
    n_nonpositive_runway = 0

    for ep in episodes:
        end_ts = parse_event_end_ts(ep.event_end)
        if end_ts is None:
            n_missing_end += 1
            continue
        trem_s = end_ts - int(ep.form_ts)
        if trem_s <= 0:
            n_nonpositive_runway += 1
            continue
        d = ep.hold_days(asof_ts=asof_ts)
        if d is None:
            continue
        trem_d = trem_s / 86400.0
        fracs.append(d / trem_d)
        qs.append(ep.peak_q_f)
        form_qs.append(ep.form_q_f)
        runways.append(trem_d)

    n = len(fracs)
    rows = []
    for p in fractions:
        alive = [(f, q, fq) for f, q, fq in zip(fracs, qs, form_qs) if f >= p]
        rows.append(
            {
                "frac_expiry_elapsed": p,
                "S": len(alive) / n if n else 0.0,
                "C_rel_peak_q": sum(q for _, q, _ in alive),
                "C_rel_form_q": sum(fq for _, _, fq in alive),
                "n_alive": len(alive),
            }
        )

    closed_fracs = []
    for ep in episodes:
        if ep.censored:
            continue
        end_ts = parse_event_end_ts(ep.event_end)
        if end_ts is None or end_ts <= int(ep.form_ts):
            continue
        d = ep.hold_days(asof_ts=asof_ts)
        if d is None:
            continue
        closed_fracs.append(d / ((end_ts - int(ep.form_ts)) / 86400.0))
    closed_fracs.sort()
    runways_sorted = sorted(runways)

    return {
        "n_eligible": n,
        "n_missing_event_end": n_missing_end,
        "n_nonpositive_runway": n_nonpositive_runway,
        "n_closed_eligible": len(closed_fracs),
        "runway_days_at_formation": {
            "min": runways_sorted[0] if runways_sorted else None,
            "p50": _pct(runways_sorted, 0.5),
            "p90": _pct(runways_sorted, 0.9),
            "max": runways_sorted[-1] if runways_sorted else None,
            "mean": statistics.mean(runways_sorted) if runways_sorted else None,
        },
        "frac_elapsed_closed": {
            "min": closed_fracs[0] if closed_fracs else None,
            "p50": _pct(closed_fracs, 0.5),
            "p90": _pct(closed_fracs, 0.9),
            "max": closed_fracs[-1] if closed_fracs else None,
            "mean": statistics.mean(closed_fracs) if closed_fracs else None,
        },
        "horizons": rows,
        "notes": [
            "S_exp(p)=share of bags with hold_days >= p * (event_end - form_ts).",
            "Excludes missing event_end and form_ts >= event_end.",
            "f can exceed 1 if held past listed event_end.",
        ],
    }


def calendar_capital_held_weekly(episodes: list[BagEpisode], *, asof_ts: int) -> list[dict[str, Any]]:
    """Step-function capital from formation/unwind events; sample week starts."""
    if not episodes:
        return []
    # Event deltas: +q at form, -q at end (or asof for open)
    deltas: list[tuple[int, float]] = []
    for ep in episodes:
        q = ep.peak_q_f  # use peak as conservative locked inventory proxy
        deltas.append((ep.form_ts, +q))
        end = ep.end_ts if ep.end_ts is not None else asof_ts
        deltas.append((end, -q))
    deltas.sort(key=lambda x: (x[0], -x[1]))  # + before - at same ts
    # Determine week grid covering range
    if not deltas:
        return []
    t0 = min(t for t, _ in deltas)
    t1 = max(t for t, _ in deltas)
    week = 7 * 86400
    # Align to UTC Monday
    start = t0 - ((t0 + 345600) % week)  # 1970-01-01 Thursday; +3d -> Monday-ish
    # simpler: just sample every week from t0
    start = t0 - (t0 % week)
    level = 0.0
    di = 0
    out = []
    t = start
    while t <= t1 + week:
        while di < len(deltas) and deltas[di][0] <= t:
            level += deltas[di][1]
            di += 1
        out.append(
            {
                "t": t,
                "date": datetime.fromtimestamp(t, tz=timezone.utc).strftime("%Y-%m-%d"),
                "capital_held_peak_q": level,
            }
        )
        t += week
    return out


def cohort_by_formation_year(episodes: list[BagEpisode], *, asof_ts: int) -> dict[str, Any]:
    by: dict[str, list[BagEpisode]] = defaultdict(list)
    for ep in episodes:
        year = datetime.fromtimestamp(ep.form_ts, tz=timezone.utc).strftime("%Y")
        by[year].append(ep)
    out = {}
    for year, eps in sorted(by.items()):
        out[year] = survival_curves(eps, horizons_days=[0, 1, 3, 7, 14, 30, 60, 90], asof_ts=asof_ts)
        out[year]["survival_vs_expiry_fraction"] = survival_vs_expiry_fraction(
            eps,
            fractions=[0.0, 0.1, 0.25, 0.5, 0.75, 0.9, 1.0],
            asof_ts=asof_ts,
        )
        out[year]["peak_q_sum"] = sum(ep.peak_q_f for ep in eps)
        out[year]["form_q_sum"] = sum(ep.form_q_f for ep in eps)
        out[year]["n_wallets"] = len({ep.wallet for ep in eps})
    return out


def demo_shortlist(
    episodes: list[BagEpisode],
    *,
    asof_ts: int,
    min_q: float = 100.0,
    min_days: float = 7.0,
    limit: int = 50,
) -> list[dict[str, Any]]:
    rows = []
    for ep in episodes:
        d = ep.hold_days(asof_ts=asof_ts)
        if d is None or d < min_days or ep.peak_q_f < min_q:
            continue
        rows.append(
            {
                "wallet": ep.wallet,
                "event_slug": ep.event_slug,
                "hold_days": round(d, 3),
                "peak_q": ep.peak_q_f,
                "form_ts": ep.form_ts,
                "form_date": datetime.fromtimestamp(ep.form_ts, tz=timezone.utc).strftime(
                    "%Y-%m-%d"
                ),
                "end_reason": ep.end_reason,
                "censored": ep.censored,
            }
        )
    rows.sort(key=lambda r: (-r["peak_q"], -r["hold_days"]))
    return rows[:limit]


def process_wallet_record(
    rec: dict[str, Any],
    *,
    events: dict[str, EventSpec],
    asset_to_events: dict[str, list[str]],
    catalog_assets: set[str],
    min_q: Decimal,
) -> list[BagEpisode]:
    wallet = str(rec.get("wallet") or "")
    activity = rec.get("activity")
    if not wallet or not isinstance(activity, list) or not activity:
        return []
    return reconstruct_episodes(
        wallet,
        activity,
        events=events,
        asset_to_events=asset_to_events,
        min_q=min_q,
        catalog_assets=catalog_assets,
    )


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--config",
        type=Path,
        default=Path("data/full-bags-persist-config.json"),
        help="Bake config with event_specs",
    )
    ap.add_argument(
        "--input-dir",
        type=Path,
        default=Path("data/full-poly-persist"),
        help="Local directory of shard parts (optional if --blob)",
    )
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
    ap.add_argument(
        "--source",
        choices=("local", "blob", "auto"),
        default="auto",
        help="auto: local parts if present else blob list",
    )
    ap.add_argument("--output-dir", type=Path, required=True)
    ap.add_argument("--min-q", type=float, default=1.0)
    ap.add_argument("--max-wallets", type=int, default=0, help="0 = all")
    ap.add_argument("--max-parts", type=int, default=0, help="0 = all parts")
    ap.add_argument("--progress-every", type=int, default=2000)
    ap.add_argument(
        "--resume",
        action="store_true",
        help="Skip parts listed in output-dir/parts_done.txt; append episodes",
    )
    ap.add_argument(
        "--seed-first-n-done",
        type=int,
        default=0,
        help="If resuming without parts_done.txt, mark first N blob parts done",
    )
    ap.add_argument("--download-attempts", type=int, default=6)
    ap.add_argument(
        "--shard-index",
        type=int,
        default=-1,
        help="If >=0, only process parts for this shard index (fleet parallel mode)",
    )
    args = ap.parse_args()

    out_dir: Path = args.output_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    cache_dir = out_dir / "_part_cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    parts_done_path = out_dir / "parts_done.txt"
    episodes_path = out_dir / "episodes.jsonl"
    min_q = Decimal(str(args.min_q))

    t0 = time.time()
    print(f"loading catalog {args.config}", flush=True)
    events, asset_to_events = load_catalog(args.config)
    catalog_assets = set(asset_to_events)
    print(
        f"catalog events={len(events)} yes_assets={len(catalog_assets)}",
        flush=True,
    )

    # Work items: (part_id, local_path|None, blob_url|None)
    work: list[tuple[str, Path | None, str | None]] = []
    if args.source in {"local", "auto"} and args.input_dir.exists():
        local_parts = list(iter_local_parts(args.input_dir))
        for p in local_parts:
            work.append((p.name, p, None))
        print(f"local_parts={len(local_parts)}", flush=True)

    use_blob = args.source == "blob" or (args.source == "auto" and not work)
    if use_blob or args.source == "blob":
        sas = args.blob_sas_file.read_text(encoding="utf-8").strip().lstrip("?")
        blob_parts = list_blob_gz(base=args.blob_base, prefix=args.blob_prefix, sas=sas)
        local_names = {pid for pid, p, _ in work if p is not None}
        added = 0
        for name, _sz in blob_parts:
            bn = Path(name).name
            if bn in local_names:
                continue
            if args.source == "auto" and work:
                continue
            url = f"{args.blob_base.rstrip('/')}/{name}?{sas}"
            work.append((bn, None, url))
            added += 1
        print(f"blob_parts_listed={len(blob_parts)} blob_queued={added}", flush=True)

    if args.shard_index is not None and args.shard_index >= 0:
        prefix = f"shard-{args.shard_index:03d}-"
        work = [w for w in work if w[0].startswith(prefix)]
        print(f"shard_filter index={args.shard_index} parts={len(work)}", flush=True)

    if args.max_parts and args.max_parts > 0:
        work = work[: args.max_parts]

    done: set[str] = set()
    if parts_done_path.exists():
        done = {
            ln.strip()
            for ln in parts_done_path.read_text(encoding="utf-8").splitlines()
            if ln.strip()
        }
    elif args.resume and args.seed_first_n_done > 0:
        done = {pid for pid, _, _ in work[: args.seed_first_n_done]}
        parts_done_path.write_text("\n".join(sorted(done)) + "\n", encoding="utf-8")
        print(f"seeded parts_done={len(done)}", flush=True)

    if args.resume and episodes_path.exists():
        ep_mode = "a"
        all_episodes = load_episodes_jsonl(episodes_path)
        n_episodes = len(all_episodes)
        print(f"resume episodes_loaded={n_episodes} parts_done={len(done)}", flush=True)
    else:
        ep_mode = "w"
        all_episodes = []
        n_episodes = 0
        if not args.resume and parts_done_path.exists():
            parts_done_path.unlink()
            done = set()

    n_wallets = 0
    n_with_activity = 0
    shards_seen: set[int] = set()
    parts_ok = 0
    parts_fail = 0
    pending = [(pid, path, url) for pid, path, url in work if pid not in done]
    print(f"work_total={len(work)} pending={len(pending)}", flush=True)

    with episodes_path.open(ep_mode, encoding="utf-8") as ep_out, parts_done_path.open(
        "a", encoding="utf-8"
    ) as done_out:
        for wi, (part_id, path, url) in enumerate(pending, 1):
            local_path = path
            try:
                if local_path is None:
                    assert url is not None
                    local_path = cache_dir / part_id
                    if not local_path.exists() or local_path.stat().st_size == 0:
                        download_blob_with_retries(
                            url,
                            local_path,
                            attempts=args.download_attempts,
                        )
                fh = open_record_stream(local_path)
            except Exception as exc:  # noqa: BLE001
                parts_fail += 1
                print(f"part_fail {part_id}: {exc}", flush=True)
                continue

            m = re.search(r"shard-(\d+)", part_id)
            if m:
                shards_seen.add(int(m.group(1)))
            try:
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
                        if args.max_wallets and n_wallets > args.max_wallets:
                            break
                        acts = rec.get("activity")
                        if isinstance(acts, list) and acts:
                            n_with_activity += 1
                        eps = process_wallet_record(
                            rec,
                            events=events,
                            asset_to_events=asset_to_events,
                            catalog_assets=catalog_assets,
                            min_q=min_q,
                        )
                        for ep in eps:
                            n_episodes += 1
                            all_episodes.append(ep)
                            ep_out.write(json.dumps(asdict(ep), separators=(",", ":")) + "\n")
                        if n_wallets % args.progress_every == 0:
                            print(
                                f"progress wallets={n_wallets} episodes={n_episodes} "
                                f"pending_parts={wi}/{len(pending)}",
                                flush=True,
                            )
            except Exception as exc:  # noqa: BLE001
                parts_fail += 1
                print(f"part_fail_read {part_id}: {exc}", flush=True)
                continue

            # Checkpoint successful part; drop cache to save disk.
            done_out.write(part_id + "\n")
            done_out.flush()
            ep_out.flush()
            parts_ok += 1
            done.add(part_id)
            if path is None:
                try:
                    (cache_dir / part_id).unlink(missing_ok=True)
                except OSError:
                    pass
            if args.max_wallets and n_wallets >= args.max_wallets:
                break
            if wi % 25 == 0 or wi == len(pending):
                print(
                    f"parts_done={parts_ok}/{len(pending)} fail={parts_fail} "
                    f"wallets={n_wallets} episodes={n_episodes} "
                    f"total_done={len(done)}/{len(work)}",
                    flush=True,
                )

    asof_ts = int(time.time())
    if all_episodes:
        asof_ts = max(
            [ep.end_ts for ep in all_episodes if ep.end_ts]
            + [ep.form_ts for ep in all_episodes]
            + [asof_ts]
        )

    horizons = [0, 0.25, 1, 3, 7, 14, 30, 60, 90, 180]
    frac_horizons = [0.0, 0.1, 0.25, 0.5, 0.75, 0.9, 1.0]
    surv = survival_curves(all_episodes, horizons_days=horizons, asof_ts=asof_ts)
    surv_exp = survival_vs_expiry_fraction(
        all_episodes, fractions=frac_horizons, asof_ts=asof_ts
    )
    cal = calendar_capital_held_weekly(all_episodes, asof_ts=asof_ts)
    cohorts = cohort_by_formation_year(all_episodes, asof_ts=asof_ts)
    demos = demo_shortlist(all_episodes, asof_ts=asof_ts, min_q=100.0, min_days=7.0)
    demos_any = demo_shortlist(all_episodes, asof_ts=asof_ts, min_q=10.0, min_days=1.0, limit=50)
    big = [ep for ep in all_episodes if ep.peak_q_f >= 100]
    surv_q100 = survival_curves(big, horizons_days=horizons, asof_ts=asof_ts)
    y2026 = [
        ep
        for ep in all_episodes
        if datetime.fromtimestamp(ep.form_ts, tz=timezone.utc).year == 2026
    ]

    summary = {
        "study": "negrisk_capital_held_vs_time",
        "method": "activity_reconstruction_compact",
        "min_q": float(min_q),
        "catalog_events": len(events),
        "parts_total": len(work),
        "parts_done": len(done),
        "parts_ok_this_run": parts_ok,
        "parts_fail_this_run": parts_fail,
        "shards_seen": len(shards_seen),
        "wallets_scanned_this_run": n_wallets,
        "wallets_with_activity_this_run": n_with_activity,
        "wallets_with_bag_episodes": len({ep.wallet for ep in all_episodes}),
        "episodes": len(all_episodes),
        "peak_q_sum": sum(ep.peak_q_f for ep in all_episodes),
        "form_q_sum": sum(ep.form_q_f for ep in all_episodes),
        "asof_ts": asof_ts,
        "asof_date": datetime.fromtimestamp(asof_ts, tz=timezone.utc).isoformat(),
        "elapsed_s": round(time.time() - t0, 2),
        "survival": surv,
        "survival_vs_expiry_fraction": surv_exp,
        "survival_q_ge_100": surv_q100,
        "survival_vs_expiry_fraction_q_ge_100": survival_vs_expiry_fraction(
            big, fractions=frac_horizons, asof_ts=asof_ts
        ),
        "survival_vs_expiry_fraction_2026": survival_vs_expiry_fraction(
            y2026, fractions=frac_horizons, asof_ts=asof_ts
        ),
        "calendar_weekly": cal,
        "cohorts_by_formation_year": cohorts,
        "demo_shortlist_q100_d7": demos,
        "demo_shortlist_q10_d1": demos_any,
        "notes": [
            "q uses matched min YES size; peak_q during open episode.",
            "Censored opens end at history end (still_open_at_history_end).",
            "Interim vs Rocklabs/on-chain fills; activity buy/sell/redeem only.",
            "Blob parts downloaded to temp with retries; parts_done.txt enables resume.",
            "survival_vs_expiry_fraction normalizes hold by (event_end - form_ts).",
        ],
    }
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    with (out_dir / "survival.csv").open("w", encoding="utf-8") as fh:
        fh.write("d_days,S,C_rel_peak_q,n_alive\n")
        for row in surv.get("horizons") or []:
            fh.write(
                f"{row['d_days']},{row['S']},{row['C_rel_peak_q']},{row['n_alive']}\n"
            )
    with (out_dir / "survival_vs_expiry_fraction.csv").open("w", encoding="utf-8") as fh:
        fh.write("frac_expiry_elapsed,S,C_rel_peak_q,C_rel_form_q,n_alive\n")
        for row in surv_exp.get("horizons") or []:
            fh.write(
                f"{row['frac_expiry_elapsed']},{row['S']},{row['C_rel_peak_q']},"
                f"{row['C_rel_form_q']},{row['n_alive']}\n"
            )
    with (out_dir / "calendar_weekly.csv").open("w", encoding="utf-8") as fh:
        fh.write("date,t,capital_held_peak_q\n")
        for row in cal:
            fh.write(f"{row['date']},{row['t']},{row['capital_held_peak_q']}\n")

    print(
        json.dumps(
            {
                k: summary[k]
                for k in (
                    "episodes",
                    "peak_q_sum",
                    "parts_done",
                    "parts_total",
                    "parts_fail_this_run",
                    "elapsed_s",
                    "wallets_with_bag_episodes",
                )
            },
            indent=2,
        ),
        flush=True,
    )
    print(f"wrote {out_dir}", flush=True)
    return 0 if parts_fail == 0 or len(done) >= len(work) else 2


if __name__ == "__main__":
    raise SystemExit(main())
