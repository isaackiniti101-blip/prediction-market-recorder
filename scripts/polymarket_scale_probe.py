"""Read-only Polymarket subscription and binary-book mirror probe.

The probe places no orders. It compares one-token-per-market and both-token
subscriptions, measures local receive lag, and checks whether the initial YES
and NO books are exact complements for the sampled binary markets.
"""

from __future__ import annotations

import argparse
import asyncio
import statistics
import time
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

import aiohttp
import orjson

from rika_pipeline.adapters.polymarket import (
    PolymarketAdapter,
    _frame_metadata,
    _literal_ping_loop,
)
from rika_pipeline.models import MarketSubscription


@dataclass(slots=True)
class ProbeResult:
    subscribed_assets: int
    frames: int = 0
    payload_bytes: int = 0
    snapshots: set[str] = field(default_factory=set)
    delta_assets: set[str] = field(default_factory=set)
    lags_ms: list[float] = field(default_factory=list)
    books: dict[str, dict[str, Any]] = field(default_factory=dict)
    kinds: dict[str, int] = field(default_factory=dict)


async def collect(asset_ids: list[str], duration: float) -> ProbeResult:
    result = ProbeResult(subscribed_assets=len(asset_ids))
    timeout = aiohttp.ClientTimeout(total=None, sock_connect=20, sock_read=None)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.ws_connect(
            "wss://ws-subscriptions-clob.polymarket.com/ws/market",
            heartbeat=None,
            receive_timeout=None,
            max_msg_size=64 * 1024 * 1024,
        ) as ws:
            await ws.send_json(
                {
                    "assets_ids": asset_ids,
                    "type": "market",
                    "custom_feature_enabled": True,
                }
            )
            stop = asyncio.Event()
            ping = asyncio.create_task(_literal_ping_loop(ws, stop))
            deadline = time.monotonic() + duration
            try:
                while time.monotonic() < deadline:
                    remaining = deadline - time.monotonic()
                    try:
                        message = await asyncio.wait_for(ws.receive(), timeout=remaining)
                    except TimeoutError:
                        break
                    received_ns = time.time_ns()
                    if message.type == aiohttp.WSMsgType.TEXT:
                        payload = message.data.encode("utf-8")
                    elif message.type == aiohttp.WSMsgType.BINARY:
                        payload = bytes(message.data)
                    elif message.type in {
                        aiohttp.WSMsgType.CLOSE,
                        aiohttp.WSMsgType.CLOSED,
                        aiohttp.WSMsgType.ERROR,
                    }:
                        break
                    else:
                        continue
                    if payload in {b"PING", b"PONG"}:
                        continue
                    result.frames += 1
                    result.payload_bytes += len(payload)
                    frame = _frame_metadata(payload)
                    result.snapshots.update(frame.snapshot_asset_ids)
                    result.delta_assets.update(frame.delta_asset_ids)
                    result.kinds[frame.kind.value] = result.kinds.get(frame.kind.value, 0) + 1
                    if frame.venue_ts_ns is not None:
                        result.lags_ms.append((received_ns - frame.venue_ts_ns) / 1_000_000)
                    _capture_books(payload, result.books)
            finally:
                stop.set()
                ping.cancel()
                await asyncio.gather(ping, return_exceptions=True)
    return result


def _capture_books(payload: bytes, books: dict[str, dict[str, Any]]) -> None:
    try:
        decoded = orjson.loads(payload)
    except orjson.JSONDecodeError:
        return
    items = decoded if isinstance(decoded, list) else [decoded]
    for item in items:
        if not isinstance(item, dict) or item.get("event_type") != "book":
            continue
        asset_id = item.get("asset_id")
        if asset_id is not None:
            books[str(asset_id)] = item


def mirror_stats(
    markets: list[MarketSubscription], books: dict[str, dict[str, Any]]
) -> dict[str, int]:
    compared = exact = best_prices = best_sizes = 0
    for market in markets:
        if len(market.asset_ids) != 2:
            continue
        first = books.get(market.asset_ids[0])
        second = books.get(market.asset_ids[1])
        if not first or not second:
            continue
        compared += 1
        first_bids = _levels(first.get("bids"))
        first_asks = _levels(first.get("asks"))
        second_bids = _levels(second.get("bids"))
        second_asks = _levels(second.get("asks"))
        mirrored_bids = {(Decimal(1) - price, size) for price, size in first_bids}
        mirrored_asks = {(Decimal(1) - price, size) for price, size in first_asks}
        if mirrored_bids == second_asks and mirrored_asks == second_bids:
            exact += 1
        if (
            first_bids
            and second_asks
            and max(p for p, _ in first_bids) + min(p for p, _ in second_asks) == Decimal(1)
        ):
            best_prices += 1
            first_size = next(
                size for price, size in first_bids if price == max(p for p, _ in first_bids)
            )
            second_size = next(
                size for price, size in second_asks if price == min(p for p, _ in second_asks)
            )
            if first_size == second_size:
                best_sizes += 1
    return {
        "markets_compared": compared,
        "exact_full_mirrors": exact,
        "complementary_best_prices": best_prices,
        "equal_best_sizes": best_sizes,
    }


def _levels(raw: Any) -> set[tuple[Decimal, Decimal]]:
    if not isinstance(raw, list):
        return set()
    return {
        (Decimal(str(level["price"])), Decimal(str(level["size"])))
        for level in raw
        if isinstance(level, dict) and "price" in level and "size" in level
    }


def summary(result: ProbeResult, duration: float) -> dict[str, Any]:
    lags = sorted(result.lags_ms)
    return {
        "subscribed_assets": result.subscribed_assets,
        "frames": result.frames,
        "frames_per_second": result.frames / duration,
        "payload_mib": result.payload_bytes / (1024 * 1024),
        "mib_per_second": result.payload_bytes / (1024 * 1024) / duration,
        "snapshot_assets": len(result.snapshots),
        "delta_assets": len(result.delta_assets),
        "kinds": result.kinds,
        "lag_ms_min": min(lags) if lags else None,
        "lag_ms_median": statistics.median(lags) if lags else None,
        "lag_ms_p95": percentile(lags, 0.95),
        "lag_ms_max": max(lags) if lags else None,
    }


def percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    index = min(len(values) - 1, max(0, round((len(values) - 1) * fraction)))
    return values[index]


async def main_async(
    markets_count: int, one_side_seconds: float, both_sides_seconds: float
) -> None:
    adapter = PolymarketAdapter(
        crypto_only=True,
        max_markets_per_venue=markets_count,
        allow_unbounded_markets=False,
    )
    try:
        started = time.monotonic()
        markets = [market for market in await adapter.discover() if len(market.asset_ids) == 2]
        discovery_seconds = time.monotonic() - started
    finally:
        await adapter.close()
    markets = markets[:markets_count]
    if len(markets) < markets_count:
        raise RuntimeError(f"only discovered {len(markets)} binary crypto markets")

    first_assets = [market.asset_ids[0] for market in markets]
    sibling_assets = {market.asset_ids[1] for market in markets}
    one_side = await collect(first_assets, one_side_seconds)
    both_assets = [asset for market in markets for asset in market.asset_ids]
    both_sides = await collect(both_assets, both_sides_seconds)

    print(
        orjson.dumps(
            {
                "markets": len(markets),
                "discovery_seconds": discovery_seconds,
                "one_token_per_market": {
                    **summary(one_side, one_side_seconds),
                    "sibling_snapshots_received": len(
                        one_side.snapshots.intersection(sibling_assets)
                    ),
                    "sibling_deltas_received": len(
                        one_side.delta_assets.intersection(sibling_assets)
                    ),
                },
                "both_tokens_per_market": summary(both_sides, both_sides_seconds),
                "mirror_check": mirror_stats(markets, both_sides.books),
            },
            option=orjson.OPT_INDENT_2,
        ).decode()
    )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--markets", type=int, default=200)
    parser.add_argument("--one-side-seconds", type=float, default=20)
    parser.add_argument("--both-sides-seconds", type=float, default=60)
    args = parser.parse_args()
    asyncio.run(main_async(args.markets, args.one_side_seconds, args.both_sides_seconds))


if __name__ == "__main__":
    main()
