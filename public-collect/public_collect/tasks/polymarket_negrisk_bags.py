"""Holder-seeded NegRisk all-YES bag inventory (public Data API).

Work unit = wallet. Discover unions top holders across NegRisk YES legs (or
loads an explicit wallet list). Each shard fetches `/positions` (+ optional
`/activity`) and detects complete bags where the wallet holds YES on every
outcome with matched size ``q``.

Config ``activity_persist`` / ``positions_persist``: ``none`` (default),
``compact`` (strip profile/media fields), or ``full`` (raw API rows). Use
``compact`` for all-time ablation corpora so history is retained.

Not a full-chain census unless you supply a wallet universe manifest.
"""

from __future__ import annotations

import json
from collections import Counter
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any
from urllib.request import urlopen

from ..http import get_json
from ..negrisk_detect import (
    NegRiskEventSpec,
    classify_exit_from_activity,
    days_until,
    detect_yes_bags,
    event_spec_from_gamma,
)
from .base import TaskContext, WorkItem

GAMMA = "https://gamma-api.polymarket.com"
DATA = "https://data-api.polymarket.com"


def _dec(value: Any) -> Decimal | None:
    if value is None:
        return None
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def _percentile(values: list[Decimal], pct: float) -> Decimal | None:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    idx = int(round((len(ordered) - 1) * pct))
    return ordered[max(0, min(idx, len(ordered) - 1))]


def _horizon_bucket(days: float | None) -> str:
    if days is None:
        return "unknown"
    if days < 1:
        return "lt_1d"
    if days < 7:
        return "1d_to_7d"
    if days < 30:
        return "7d_to_30d"
    return "gte_30d"


def discover_negrisk_events(ctx: TaskContext) -> list[dict[str, Any]]:
    max_events = int(ctx.config.get("max_events", 40))
    closed = bool(ctx.config.get("include_closed", False))
    min_days = ctx.config.get("min_days_to_end")
    max_days = ctx.config.get("max_days_to_end")
    min_outcomes = int(ctx.config.get("min_outcomes", 3))
    max_pages = int(ctx.config.get("max_pages", 120))
    out: list[dict[str, Any]] = []
    offset = 0
    page_size = 50
    pages = 0
    while len(out) < max_events and pages < max_pages:
        batch = get_json(
            f"{GAMMA}/events",
            {
                "limit": page_size,
                "offset": offset,
                "closed": str(closed).lower(),
                "order": "volume24hr",
                "ascending": "false",
            },
            min_interval_s=ctx.http_min_interval_s,
        )
        pages += 1
        if not isinstance(batch, list) or not batch:
            break
        for event in batch:
            if not isinstance(event, dict) or not event.get("negRisk"):
                continue
            markets = event.get("markets") or []
            if len(markets) < min_outcomes:
                continue
            end_date = event.get("endDate") or event.get("end_date") or event.get("endDateIso")
            days = days_until(str(end_date) if end_date else None)
            if min_days is not None and (days is None or days < float(min_days)):
                continue
            if max_days is not None and (days is None or days > float(max_days)):
                continue
            out.append(event)
            if len(out) >= max_events:
                break
        if len(batch) < page_size:
            break
        offset += page_size
    return out


def specs_from_events(events: list[dict[str, Any]]) -> list[NegRiskEventSpec]:
    specs: list[NegRiskEventSpec] = []
    for event in events:
        spec = event_spec_from_gamma(event)
        if spec is not None:
            specs.append(spec)
    return specs


def spec_to_dict(spec: NegRiskEventSpec) -> dict[str, Any]:
    return {
        "event_slug": spec.event_slug,
        "event_title": spec.event_title,
        "yes_assets": list(spec.yes_assets),
        "condition_ids": list(spec.condition_ids),
        "market_titles": list(spec.market_titles),
        "end_date": spec.end_date,
        "volume_24hr": spec.volume_24hr,
    }


def spec_from_dict(row: dict[str, Any]) -> NegRiskEventSpec:
    return NegRiskEventSpec(
        event_slug=str(row["event_slug"]),
        event_title=str(row.get("event_title") or row["event_slug"]),
        yes_assets=tuple(str(a) for a in row["yes_assets"]),
        condition_ids=tuple(str(c) for c in row["condition_ids"]),
        market_titles=tuple(str(t) for t in row.get("market_titles") or []),
        end_date=str(row["end_date"]) if row.get("end_date") else None,
        volume_24hr=float(row["volume_24hr"]) if row.get("volume_24hr") is not None else None,
    )


def holders_for_condition(
    condition_id: str,
    *,
    yes_token: str,
    limit: int,
    min_interval_s: float,
) -> list[str]:
    payload = get_json(
        f"{DATA}/holders",
        {"market": condition_id, "limit": limit},
        min_interval_s=min_interval_s,
    )
    wallets: list[str] = []
    if isinstance(payload, list):
        rows: list[Any] = payload
    elif isinstance(payload, dict):
        rows = payload.get("holders") or payload.get("data") or [payload]
    else:
        rows = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        token = str(row.get("token") or row.get("asset") or "")
        nested = row.get("holders")
        if isinstance(nested, list):
            if token and token != yes_token:
                continue
            for holder in nested:
                if not isinstance(holder, dict):
                    continue
                wallet = (
                    holder.get("proxyWallet")
                    or holder.get("user")
                    or holder.get("address")
                    or holder.get("wallet")
                )
                if wallet:
                    wallets.append(str(wallet))
            continue
        wallet = (
            row.get("proxyWallet")
            or row.get("user")
            or row.get("address")
            or row.get("wallet")
        )
        if wallet:
            wallets.append(str(wallet))
    seen: set[str] = set()
    unique: list[str] = []
    for wallet in wallets:
        if wallet in seen:
            continue
        seen.add(wallet)
        unique.append(wallet)
        if len(unique) >= limit:
            break
    return unique


def positions_for_wallet(wallet: str, *, min_interval_s: float) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    offset = 0
    while True:
        batch = get_json(
            f"{DATA}/positions",
            {
                "user": wallet,
                "sizeThreshold": 0,
                "limit": 100,
                "offset": offset,
            },
            min_interval_s=min_interval_s,
        )
        if not isinstance(batch, list) or not batch:
            break
        out.extend([row for row in batch if isinstance(row, dict)])
        if len(batch) < 100:
            break
        offset += len(batch)
        if offset > 2000:
            break
    return out


def activity_for_wallet(
    wallet: str, *, limit: int, min_interval_s: float
) -> list[dict[str, Any]]:
    """Fetch wallet /activity pages.

    ``limit <= 0`` means unbounded: paginate until history is exhausted.

    Polymarket Data API caps ``offset`` at 5000 and, if ``start`` is omitted/0,
    defaults to roughly the last ~3 years. For full history we pass ``start=1``
    and walk older ``end`` windows when a window fills the offset budget.
    """
    # API maxima from docs: limit<=500, offset<=5000.
    page_size = 500
    max_offset = 5000
    unbounded = limit <= 0

    def _fetch(*, offset: int, end: int | None) -> list[dict[str, Any]]:
        params: dict[str, Any] = {
            "user": wallet,
            "limit": page_size,
            "offset": offset,
            # Positive start disables the ~3y default window (docs: pass 1 for full history).
            "start": 1,
            "sortBy": "TIMESTAMP",
            "sortDirection": "DESC",
        }
        if end is not None:
            params["end"] = end
        batch = get_json(
            f"{DATA}/activity",
            params,
            min_interval_s=min_interval_s,
        )
        if not isinstance(batch, list):
            return []
        return [row for row in batch if isinstance(row, dict)]

    out: list[dict[str, Any]] = []
    seen: set[tuple[Any, ...]] = set()
    end: int | None = None

    for _window in range(10_000):
        if not unbounded and len(out) >= limit:
            break

        oldest_in_window: int | None = None
        added_in_window = 0
        hit_offset_cap = False
        offset = 0

        while offset <= max_offset:
            if not unbounded and len(out) >= limit:
                break
            try:
                batch = _fetch(offset=offset, end=end)
            except Exception:
                break
            if not batch:
                break

            for row in batch:
                key = (
                    row.get("transactionHash"),
                    row.get("timestamp"),
                    row.get("asset"),
                    row.get("type"),
                    row.get("side"),
                    row.get("size"),
                    row.get("price"),
                    row.get("outcomeIndex"),
                )
                if key in seen:
                    continue
                seen.add(key)
                out.append(row)
                added_in_window += 1
                try:
                    ts_i = int(row["timestamp"]) if row.get("timestamp") is not None else None
                except (TypeError, ValueError):
                    ts_i = None
                if ts_i is not None and (
                    oldest_in_window is None or ts_i < oldest_in_window
                ):
                    oldest_in_window = ts_i

            if len(batch) < page_size:
                break
            offset += len(batch)
            if offset > max_offset:
                hit_offset_cap = True
                break
            if offset >= max_offset:
                hit_offset_cap = True
                break

        if added_in_window == 0 or oldest_in_window is None:
            break
        if not hit_offset_cap:
            break
        if end is not None and oldest_in_window >= end:
            break
        end = oldest_in_window

    if not unbounded:
        return out[:limit]
    return out



def compact_activity_row(row: dict[str, Any]) -> dict[str, Any]:
    """Strip profile/media fields; keep trade/history fields for ablations."""
    out: dict[str, Any] = {}
    for key in (
        "timestamp",
        "type",
        "side",
        "asset",
        "conditionId",
        "size",
        "usdcSize",
        "price",
        "outcome",
        "outcomeIndex",
        "eventSlug",
        "slug",
        "transactionHash",
    ):
        if key in row and row[key] is not None:
            out[key] = row[key]
    return out


def compact_position_row(row: dict[str, Any]) -> dict[str, Any]:
    """Keep position fields needed for bag / inventory ablations."""
    out: dict[str, Any] = {}
    for key in (
        "asset",
        "conditionId",
        "outcome",
        "outcomeIndex",
        "size",
        "avgPrice",
        "curPrice",
        "currentValue",
        "initialValue",
        "cashPnl",
        "percentPnl",
        "realizedPnl",
        "totalBought",
        "negativeRisk",
        "eventSlug",
        "slug",
        "endDate",
        "redeemable",
        "mergeable",
    ):
        if key in row and row[key] is not None:
            out[key] = row[key]
    return out


def _persist_mode(raw: Any, *, default: str = "none") -> str:
    """Normalize activity/positions persist mode: none|compact|full."""
    if raw is True:
        return "compact"
    if raw is False or raw is None:
        text = default
    else:
        text = str(raw).strip().lower() or default
    if text in {"1", "true", "yes", "on"}:
        return "compact"
    if text in {"0", "false", "no", "off", "none", "counts", "counts_only"}:
        return "none"
    if text in {"compact", "full"}:
        return text
    return default

def _load_wallet_lines(text: str) -> list[str]:
    wallets: list[str] = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("{"):
            row = json.loads(line)
            wallet = str(row.get("item_id") or row.get("wallet") or row.get("address") or "")
        else:
            wallet = line
        if wallet:
            wallets.append(wallet)
    return wallets


def _wallets_from_config(ctx: TaskContext) -> list[str] | None:
    raw = ctx.config.get("wallets")
    if isinstance(raw, list) and raw:
        return [str(w) for w in raw if w]
    path = ctx.config.get("wallets_path")
    if path:
        return _load_wallet_lines(Path(str(path)).read_text(encoding="utf-8"))
    url = ctx.config.get("wallets_url")
    if url:
        with urlopen(str(url), timeout=120) as resp:  # noqa: S310 — operator-supplied URL
            return _load_wallet_lines(resp.read().decode("utf-8"))
    return None


class PolymarketNegriskBagsTask:
    name = "polymarket_negrisk_bags"

    def __init__(self) -> None:
        self._specs_cache: list[NegRiskEventSpec] | None = None

    def bake_config(self, ctx: TaskContext) -> dict[str, Any]:
        """Return config overlay with event_specs for fleet packaging."""
        specs = self._resolve_specs(ctx)
        return {
            "event_specs": [spec_to_dict(s) for s in specs],
            "event_slug_count": len(specs),
        }

    def _resolve_specs(self, ctx: TaskContext) -> list[NegRiskEventSpec]:
        if self._specs_cache is not None:
            return self._specs_cache
        baked = ctx.config.get("event_specs")
        if isinstance(baked, list) and baked:
            self._specs_cache = [
                spec_from_dict(row) for row in baked if isinstance(row, dict)
            ]
            return self._specs_cache
        events = discover_negrisk_events(ctx)
        self._specs_cache = specs_from_events(events)
        return self._specs_cache

    def discover(self, ctx: TaskContext) -> list[WorkItem]:
        explicit = _wallets_from_config(ctx)
        if explicit is not None:
            # Still resolve/bake specs so package jobs share one catalog.
            self._resolve_specs(ctx)
            seen: set[str] = set()
            items: list[WorkItem] = []
            for wallet in explicit:
                key = wallet.lower()
                if key in seen:
                    continue
                seen.add(key)
                items.append(WorkItem(item_id=wallet, payload={"wallet": wallet}))
            return items

        specs = self._resolve_specs(ctx)
        holders_per = int(ctx.config.get("holders_per_market", 40))
        seed_legs = int(ctx.config.get("seed_legs", 3))
        wallet_seeds: dict[str, set[str]] = {}
        for spec in specs:
            for idx in range(min(seed_legs, len(spec.yes_assets))):
                try:
                    holders = holders_for_condition(
                        spec.condition_ids[idx],
                        yes_token=spec.yes_assets[idx],
                        limit=holders_per,
                        min_interval_s=ctx.http_min_interval_s,
                    )
                except Exception:
                    holders = []
                for wallet in holders:
                    wallet_seeds.setdefault(wallet, set()).add(spec.event_slug)

        return [
            WorkItem(
                item_id=wallet,
                payload={
                    "wallet": wallet,
                    "seed_events": sorted(events),
                },
            )
            for wallet, events in sorted(wallet_seeds.items())
        ]

    def run_item(self, item: WorkItem, ctx: TaskContext) -> dict[str, Any]:
        wallet = str(item.payload.get("wallet") or item.item_id)
        specs = self._resolve_specs(ctx)
        minimum_q = Decimal(str(ctx.config.get("minimum_q", "10")))
        require_edge = bool(ctx.config.get("require_edge", False))
        classify_exit = bool(ctx.config.get("classify_exit", True))
        # 0 / negative = unbounded pagination until short/empty page.
        activity_limit = int(ctx.config.get("activity_limit", 200))
        activity_mode = str(ctx.config.get("activity_mode", "bags_only") or "bags_only")
        always_activity = activity_mode.strip().lower() == "always"
        activity_persist = _persist_mode(ctx.config.get("activity_persist"), default="none")
        positions_persist = _persist_mode(ctx.config.get("positions_persist"), default="none")

        positions = positions_for_wallet(wallet, min_interval_s=ctx.http_min_interval_s)
        bags = detect_yes_bags(
            wallet,
            positions,
            specs,
            minimum_q=minimum_q,
            require_edge=require_edge,
        )
        activity: list[dict[str, Any]] = []
        fetch_activity = always_activity or (bool(bags) and classify_exit)
        if fetch_activity:
            try:
                activity = activity_for_wallet(
                    wallet, limit=activity_limit, min_interval_s=ctx.http_min_interval_s
                )
            except Exception:
                activity = []

        bag_rows: list[dict[str, Any]] = []
        for bag in bags:
            row = bag.to_dict()
            if classify_exit and activity:
                row["exit_class"] = classify_exit_from_activity(
                    activity,
                    yes_assets=[str(leg["asset"]) for leg in bag.legs],
                )
            elif classify_exit and not activity and bags:
                # Activity fetch failed or empty — still mark unknown.
                row["exit_class"] = classify_exit_from_activity(
                    [],
                    yes_assets=[str(leg["asset"]) for leg in bag.legs],
                )
            else:
                row["exit_class"] = "unknown"
            bag_rows.append(row)

        record: dict[str, Any] = {
            "task": self.name,
            "item_id": item.item_id,
            "wallet": wallet,
            "position_count": len(positions),
            "bag_count": len(bag_rows),
            "bags": bag_rows,
            "activity_count": len(activity),
            "activity_mode": activity_mode,
            "activity_persist": activity_persist,
            "positions_persist": positions_persist,
            "seed_events": item.payload.get("seed_events"),
        }
        if activity_persist == "compact":
            record["activity"] = [compact_activity_row(row) for row in activity]
        elif activity_persist == "full":
            record["activity"] = activity
        if positions_persist == "compact":
            record["positions"] = [compact_position_row(row) for row in positions]
        elif positions_persist == "full":
            record["positions"] = positions
        return record

    def reduce(self, records: list[dict[str, Any]], ctx: TaskContext) -> dict[str, Any]:
        bag_rows: list[dict[str, Any]] = []
        wallets_with_bags = 0
        errors = 0
        for record in records:
            if record.get("error"):
                errors += 1
                continue
            bags = record.get("bags") or []
            if bags:
                wallets_with_bags += 1
            for bag in bags:
                if isinstance(bag, dict):
                    bag_rows.append(bag)

        qs = [_dec(row.get("matched_q")) for row in bag_rows]
        qs_ok = [q for q in qs if q is not None]
        edges = [_dec(row.get("edge")) for row in bag_rows]
        edges_ok = [e for e in edges if e is not None]
        marks = [_dec(row.get("mark_value")) for row in bag_rows]
        marks_ok = [m for m in marks if m is not None]
        exit_counts = Counter(str(row.get("exit_class") or "unknown") for row in bag_rows)
        horizon_vals: list[str] = []
        for row in bag_rows:
            raw_days = row.get("days_to_end")
            days: float | None
            if raw_days is None:
                days = None
            else:
                try:
                    days = float(raw_days)
                except (TypeError, ValueError):
                    days = None
            horizon_vals.append(_horizon_bucket(days))
        horizon = Counter(horizon_vals)
        by_event = Counter(str(row.get("event_slug") or "") for row in bag_rows)

        bag_rows_sorted = sorted(
            bag_rows,
            key=lambda row: (_dec(row.get("matched_q")) or Decimal(0), _dec(row.get("mark_value")) or Decimal(0)),
            reverse=True,
        )
        top_n = int(ctx.config.get("reduce_top_bags", 50))
        survivors = [
            row
            for row in bag_rows_sorted
            if (row.get("days_to_end") is not None and float(row["days_to_end"]) >= 14)
            or str(row.get("exit_class")) == "open"
        ]

        return {
            "task": self.name,
            "wallets_scanned": len(records),
            "wallets_with_bags": wallets_with_bags,
            "errors": errors,
            "bags_found": len(bag_rows),
            "exit_counts": dict(exit_counts),
            "horizon_buckets": dict(horizon),
            "edge_positive": sum(1 for e in edges_ok if e > 0),
            "q_sum": str(sum(qs_ok)) if qs_ok else "0",
            "q_median": str(_percentile(qs_ok, 0.5) or 0),
            "q_p90": str(_percentile(qs_ok, 0.9) or 0),
            "q_max": str(max(qs_ok)) if qs_ok else "0",
            "mark_sum": str(sum(marks_ok)) if marks_ok else "0",
            "top_events": by_event.most_common(20),
            "top_bags": bag_rows_sorted[:top_n],
            "survivor_candidates": survivors[:top_n],
        }
