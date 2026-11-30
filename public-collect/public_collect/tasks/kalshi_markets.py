"""Kalshi public market snapshot (read-only, no auth).

Not a custody / financing venue for Emmett today (account-ledger). Useful as a
**longevity and volume benchmark**: Kalshi currently concentrates far more
prediction-market activity than crypto venues, so intervenue crypto↔Kalshi arb
is not the near-term product path. Tracking Kalshi open interest / volume over
time supports the claim that large books can persist when crypto venues scale.
"""

from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Any

from ..http import get_json
from .base import TaskContext, WorkItem

# Both hosts serve the public Trade API; elections host is the documented
# unauthenticated quick-start base.
KALSHI = "https://api.elections.kalshi.com/trade-api/v2"


def _dec(value: Any) -> Decimal | None:
    if value is None:
        return None
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def _market_record(market: dict[str, Any]) -> dict[str, Any]:
    yes_bid = _dec(market.get("yes_bid_dollars"))
    yes_ask = _dec(market.get("yes_ask_dollars"))
    spread = None
    if yes_bid is not None and yes_ask is not None:
        spread = yes_ask - yes_bid
    return {
        "venue": "kalshi",
        "ticker": market.get("ticker"),
        "event_ticker": market.get("event_ticker"),
        "title": market.get("title"),
        "status": market.get("status"),
        "market_type": market.get("market_type"),
        "close_time": market.get("close_time"),
        "volume_fp": str(_dec(market.get("volume_fp")) or Decimal("0")),
        "volume_24h_fp": str(_dec(market.get("volume_24h_fp")) or Decimal("0")),
        "open_interest_fp": str(_dec(market.get("open_interest_fp")) or Decimal("0")),
        "liquidity_dollars": str(_dec(market.get("liquidity_dollars")) or Decimal("0")),
        "yes_bid_dollars": str(yes_bid) if yes_bid is not None else None,
        "yes_ask_dollars": str(yes_ask) if yes_ask is not None else None,
        "spread_dollars": str(spread) if spread is not None else None,
        "last_price_dollars": (
            str(_dec(market.get("last_price_dollars")))
            if market.get("last_price_dollars") is not None
            else None
        ),
    }


class KalshiMarketsTask:
    name = "kalshi_markets"

    def discover(self, ctx: TaskContext) -> list[WorkItem]:
        max_markets = int(ctx.config.get("max_markets", 500))
        # API order is not volume-ranked; scan a wider window then keep top-N.
        scan_markets = int(ctx.config.get("scan_markets", max(max_markets * 4, 1000)))
        status = str(ctx.config.get("status", "open"))
        page_limit = 200
        cursor: str | None = None
        scanned: list[WorkItem] = []
        while len(scanned) < scan_markets:
            params: dict[str, Any] = {"limit": page_limit, "status": status}
            if cursor:
                params["cursor"] = cursor
            payload = get_json(
                f"{KALSHI}/markets",
                params,
                min_interval_s=ctx.http_min_interval_s,
            )
            if not isinstance(payload, dict):
                break
            markets = payload.get("markets") or []
            if not isinstance(markets, list) or not markets:
                break
            for market in markets:
                if not isinstance(market, dict):
                    continue
                ticker = str(market.get("ticker") or "")
                if not ticker:
                    continue
                scanned.append(WorkItem(item_id=ticker, payload=_market_record(market)))
                if len(scanned) >= scan_markets:
                    break
            cursor = payload.get("cursor") or None
            if not cursor:
                break
        scanned.sort(
            key=lambda item: _dec(item.payload.get("volume_fp")) or Decimal("0"),
            reverse=True,
        )
        return scanned[:max_markets]

    def run_item(self, item: WorkItem, ctx: TaskContext) -> dict[str, Any]:
        # Manifest already carries the snapshot fields; optional refresh by ticker.
        if not bool(ctx.config.get("refresh_market", False)):
            return {"task": self.name, "item_id": item.item_id, **item.payload}
        payload = get_json(
            f"{KALSHI}/markets/{item.item_id}",
            min_interval_s=ctx.http_min_interval_s,
        )
        market = payload.get("market") if isinstance(payload, dict) else None
        if not isinstance(market, dict):
            return {"task": self.name, "item_id": item.item_id, **item.payload}
        return {"task": self.name, "item_id": item.item_id, **_market_record(market)}

    def reduce(self, records: list[dict[str, Any]], ctx: TaskContext) -> dict[str, Any]:
        clean = [r for r in records if not r.get("error")]
        vol = sum((_dec(r.get("volume_fp")) or Decimal("0")) for r in clean)
        vol24 = sum((_dec(r.get("volume_24h_fp")) or Decimal("0")) for r in clean)
        oi = sum((_dec(r.get("open_interest_fp")) or Decimal("0")) for r in clean)
        liq = sum((_dec(r.get("liquidity_dollars")) or Decimal("0")) for r in clean)
        top = sorted(
            clean,
            key=lambda r: _dec(r.get("volume_fp")) or Decimal("0"),
            reverse=True,
        )[:15]
        return {
            "task": self.name,
            "venue": "kalshi",
            "role": (
                "volume_longevity_benchmark — not a vault custody target; "
                "account-ledger venue excluded from native financing"
            ),
            "markets": len(clean),
            "volume_fp_sum": str(vol),
            "volume_24h_fp_sum": str(vol24),
            "open_interest_fp_sum": str(oi),
            "liquidity_dollars_sum": str(liq),
            "top_by_volume": [
                {
                    "ticker": r.get("ticker"),
                    "title": r.get("title"),
                    "volume_fp": r.get("volume_fp"),
                    "open_interest_fp": r.get("open_interest_fp"),
                    "event_ticker": r.get("event_ticker"),
                }
                for r in top
            ],
        }
