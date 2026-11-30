"""Public combinatorial canary on Polymarket multi-outcome / NegRisk events.

For each event, read outcome YES mid/ask proxies from Gamma market fields and
flag Σ YES ask (or last trade / bestAsk) materially below 1.0 — a long-all-YES
style inconsistency surface. Market-level only; no wallets or auth.
"""

from __future__ import annotations

import json
from decimal import Decimal, InvalidOperation
from typing import Any

from ..http import get_json
from .base import TaskContext, WorkItem

GAMMA = "https://gamma-api.polymarket.com"


def _dec(value: Any) -> Decimal | None:
    if value is None:
        return None
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def _first_yes_ask(market: dict[str, Any]) -> Decimal | None:
    """Best-effort YES ask / price proxy from Gamma market payload."""
    for key in ("bestAsk", "best_ask"):
        d = _dec(market.get(key))
        if d is not None:
            return d
    # outcomePrices often JSON string "[yes, no]"
    raw = market.get("outcomePrices") or market.get("outcome_prices")
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            parsed = None
    else:
        parsed = raw
    if isinstance(parsed, (list, tuple)) and parsed:
        return _dec(parsed[0])
    last = _dec(market.get("lastTradePrice") or market.get("last_trade_price"))
    return last


def evaluate_event(event: dict[str, Any]) -> dict[str, Any]:
    markets = event.get("markets") or []
    if not isinstance(markets, list):
        markets = []
    legs: list[dict[str, Any]] = []
    yes_sum = Decimal("0")
    missing = 0
    for market in markets:
        if not isinstance(market, dict):
            continue
        if market.get("closed") is True:
            continue
        ask = _first_yes_ask(market)
        question = str(market.get("question") or market.get("slug") or market.get("id") or "")
        cid = str(market.get("conditionId") or market.get("condition_id") or "")
        if ask is None:
            missing += 1
            legs.append({"question": question, "condition_id": cid, "yes_ask": None})
            continue
        yes_sum += ask
        legs.append(
            {
                "question": question,
                "condition_id": cid,
                "yes_ask": str(ask),
            }
        )
    gap = Decimal("1") - yes_sum if legs and missing == 0 else None
    return {
        "n_legs": len(legs),
        "missing_prices": missing,
        "yes_ask_sum": str(yes_sum) if legs else None,
        "gap_to_one": str(gap) if gap is not None else None,
        "flag_sum_below_one": bool(gap is not None and gap > Decimal("0.01")),
        "legs": legs,
    }


class PolymarketCombinatorialTask:
    name = "polymarket_combinatorial"

    def discover(self, ctx: TaskContext) -> list[WorkItem]:
        max_events = int(ctx.config.get("max_events", 100))
        negrisk_only = bool(ctx.config.get("negrisk_only", True))
        page_size = 50
        offset = 0
        items: list[WorkItem] = []
        while len(items) < max_events:
            batch = get_json(
                f"{GAMMA}/events",
                {
                    "active": "true",
                    "closed": "false",
                    "limit": page_size,
                    "offset": offset,
                },
                min_interval_s=ctx.http_min_interval_s,
            )
            if not isinstance(batch, list) or not batch:
                break
            for row in batch:
                if not isinstance(row, dict):
                    continue
                is_negrisk = bool(row.get("negRisk") or row.get("enableNegRisk"))
                if negrisk_only and not is_negrisk:
                    continue
                markets = row.get("markets") or []
                if not isinstance(markets, list) or len(markets) < 2:
                    continue
                slug = str(row.get("slug") or row.get("id") or "")
                if not slug:
                    continue
                items.append(
                    WorkItem(
                        item_id=slug,
                        payload={
                            "id": row.get("id"),
                            "slug": slug,
                            "title": row.get("title"),
                            "negrisk": is_negrisk,
                            "endDate": row.get("endDate"),
                            "markets": markets,
                        },
                    )
                )
                if len(items) >= max_events:
                    break
            if len(batch) < page_size:
                break
            offset += page_size
        return items

    def run_item(self, item: WorkItem, ctx: TaskContext) -> dict[str, Any]:
        # Prefer manifest payload; optionally refresh by slug.
        event: dict[str, Any] = dict(item.payload)
        slug = str(item.payload.get("slug") or item.item_id)
        if bool(ctx.config.get("refresh_event", True)):
            try:
                fresh = get_json(
                    f"{GAMMA}/events",
                    {"slug": slug},
                    min_interval_s=ctx.http_min_interval_s,
                )
                if isinstance(fresh, list) and fresh and isinstance(fresh[0], dict):
                    event = fresh[0]
                elif isinstance(fresh, dict):
                    event = fresh
            except Exception:
                event = dict(item.payload)
        evaluation = evaluate_event(event)
        return {
            "task": self.name,
            "item_id": item.item_id,
            "slug": item.payload.get("slug"),
            "title": event.get("title") or item.payload.get("title"),
            "negrisk": bool(event.get("negRisk") or event.get("enableNegRisk") or item.payload.get("negrisk")),
            "endDate": event.get("endDate") or item.payload.get("endDate"),
            **evaluation,
        }

    def reduce(self, records: list[dict[str, Any]], ctx: TaskContext) -> dict[str, Any]:
        flagged = [r for r in records if r.get("flag_sum_below_one")]
        gaps: list[Decimal] = []
        for r in flagged:
            g = _dec(r.get("gap_to_one"))
            if g is not None:
                gaps.append(g)
        gaps.sort()
        return {
            "task": self.name,
            "events_evaluated": len(records),
            "flagged_sum_below_one": len(flagged),
            "flag_rate": (len(flagged) / len(records)) if records else 0.0,
            "gap_median": str(gaps[len(gaps) // 2]) if gaps else None,
            "gap_max": str(gaps[-1]) if gaps else None,
            "top_flags": sorted(
                flagged,
                key=lambda r: _dec(r.get("gap_to_one")) or Decimal("0"),
                reverse=True,
            )[:20],
        }
