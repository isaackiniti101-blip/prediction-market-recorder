from __future__ import annotations

import asyncio
import contextlib
import logging
import pathlib
import time
import uuid
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any

import aiohttp
import orjson

from ..backoff import ExponentialBackoff
from ..http import RateLimitedHttpClient
from ..models import EventKind, MarketSubscription, RawMarketEvent
from ..selection import select_markets
from .base import EventEmitter, VenueAdapter

logger = logging.getLogger(__name__)


def _chunks(values: list[str], size: int) -> Iterable[list[str]]:
    if size <= 0:
        raise ValueError("chunk size must be positive")
    for offset in range(0, len(values), size):
        yield values[offset : offset + size]


def _safe_shards(values: list[str], size: int) -> list[list[str]]:
    """Return deterministic, duplicate-free shards that never exceed size."""

    return list(_chunks(sorted(set(values)), size))


def _safe_market_shards(subscriptions: list[MarketSubscription], size: int) -> list[list[str]]:
    """Pack complete market token sets without splitting a freshness domain."""

    if size <= 0:
        raise ValueError("shard size must be positive")
    shards: list[list[str]] = []
    current: list[str] = []
    assigned: set[str] = set()
    for subscription in sorted(subscriptions, key=lambda item: item.market_id):
        group = sorted(set(subscription.asset_ids))
        if len(group) > size:
            raise ValueError(
                f"market {subscription.market_id} has {len(group)} assets, above shard size {size}"
            )
        overlap = assigned.intersection(group)
        if overlap:
            raise ValueError(
                f"Polymarket asset appears in multiple market groups: {sorted(overlap)!r}"
            )
        if current and len(current) + len(group) > size:
            shards.append(current)
            current = []
        current.extend(group)
        assigned.update(group)
    if current:
        shards.append(current)
    return shards


def _json_list(value: Any) -> list[str]:
    if isinstance(value, str):
        try:
            value = orjson.loads(value)
        except orjson.JSONDecodeError:
            return []
    return [str(item) for item in value] if isinstance(value, list) else []


def _string(value: Any) -> str | None:
    return None if value is None else str(value)


def _timestamp_ns(value: Any) -> int | None:
    """Parse Unix timestamps without losing precision through float conversion."""

    if value is None or isinstance(value, bool):
        return None
    try:
        timestamp = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None

    magnitude = abs(timestamp)
    if magnitude < Decimal("100000000000"):
        multiplier = Decimal("1000000000")  # seconds
    elif magnitude < Decimal("100000000000000"):
        multiplier = Decimal("1000000")  # milliseconds
    elif magnitude < Decimal("100000000000000000"):
        multiplier = Decimal("1000")  # microseconds
    else:
        multiplier = Decimal(1)  # nanoseconds
    try:
        return int(timestamp * multiplier)
    except (ValueError, OverflowError):
        return None


_EVENT_KINDS = {
    "book": EventKind.BOOK_SNAPSHOT,
    "price_change": EventKind.BOOK_DELTA,
    "best_bid_ask": EventKind.BOOK_DELTA,
    "last_trade_price": EventKind.TRADE,
    "tick_size_change": EventKind.MARKET_STATUS,
    "market_resolved": EventKind.MARKET_STATUS,
    "new_market": EventKind.MARKET_STATUS,
}


@dataclass(frozen=True, slots=True)
class _FrameMetadata:
    kind: EventKind
    market_id: str | None
    asset_id: str | None
    venue_ts_ns: int | None
    event_types: tuple[str, ...] = ()
    market_ids: tuple[str, ...] = ()
    asset_ids: tuple[str, ...] = ()
    snapshot_asset_ids: tuple[str, ...] = ()
    delta_asset_ids: tuple[str, ...] = ()


def _frame_metadata(payload: bytes) -> _FrameMetadata:
    try:
        decoded = orjson.loads(payload)
    except orjson.JSONDecodeError:
        return _FrameMetadata(EventKind.UNKNOWN, None, None, None)

    raw_items = decoded if isinstance(decoded, list) else [decoded]
    items = [item for item in raw_items if isinstance(item, dict)]
    if not items:
        return _FrameMetadata(EventKind.UNKNOWN, None, None, None)

    event_types: list[str] = []
    markets: set[str] = set()
    assets: set[str] = set()
    snapshot_assets: set[str] = set()
    delta_assets: set[str] = set()
    timestamps: list[int] = []
    kinds: set[EventKind] = set()

    for item in items:
        event_type = str(item.get("event_type") or item.get("type") or "").lower()
        event_types.append(event_type)
        kinds.add(_EVENT_KINDS.get(event_type, EventKind.UNKNOWN))

        market_id = _string(item.get("market") or item.get("condition_id"))
        if market_id:
            markets.add(market_id)

        item_assets: set[str] = set()
        asset_id = _string(item.get("asset_id"))
        if asset_id:
            item_assets.add(asset_id)
        if event_type in {"new_market", "market_resolved"}:
            lifecycle_assets = item.get("assets_ids") or item.get("clob_token_ids")
            if isinstance(lifecycle_assets, list):
                item_assets.update(str(value) for value in lifecycle_assets)
        if event_type == "price_change":
            changes = item.get("price_changes")
            if isinstance(changes, list):
                item_assets.update(
                    str(change["asset_id"])
                    for change in changes
                    if isinstance(change, dict) and change.get("asset_id") is not None
                )
            delta_assets.update(item_assets)
        elif event_type == "best_bid_ask":
            delta_assets.update(item_assets)
        elif event_type == "book":
            snapshot_assets.update(item_assets)
        assets.update(item_assets)

        timestamp = _timestamp_ns(item.get("timestamp"))
        if timestamp is not None:
            timestamps.append(timestamp)

    kind = next(iter(kinds)) if len(kinds) == 1 else EventKind.UNKNOWN
    market_ids = tuple(sorted(markets))
    asset_ids = tuple(sorted(assets))
    venue_ts_ns = timestamps[0] if timestamps and len(set(timestamps)) == 1 else None
    return _FrameMetadata(
        kind=kind,
        market_id=market_ids[0] if len(market_ids) == 1 else None,
        asset_id=asset_ids[0] if len(asset_ids) == 1 else None,
        venue_ts_ns=venue_ts_ns,
        event_types=tuple(event_types),
        market_ids=market_ids,
        asset_ids=asset_ids,
        snapshot_asset_ids=tuple(sorted(snapshot_assets)),
        delta_asset_ids=tuple(sorted(delta_assets)),
    )


def _event_metadata(payload: bytes) -> tuple[EventKind, str | None, str | None, int | None]:
    """Compatibility tuple for callers that need only primary frame metadata."""

    frame = _frame_metadata(payload)
    return frame.kind, frame.market_id, frame.asset_id, frame.venue_ts_ns


def _freshness_metadata(frame: _FrameMetadata, synced_assets: set[str]) -> dict[str, Any]:
    """Annotate frames so consumers fail closed until a post-connect book arrives."""

    metadata: dict[str, Any] = {
        "event_types": frame.event_types,
        "asset_ids": frame.asset_ids,
        "market_ids": frame.market_ids,
        "full_replacement": bool(frame.snapshot_asset_ids),
        "absolute_level_sizes": "price_change" in frame.event_types,
    }
    if frame.snapshot_asset_ids:
        synced_assets.update(frame.snapshot_asset_ids)
        metadata["book_fresh"] = True
    elif frame.delta_asset_ids:
        fresh = sorted(set(frame.delta_asset_ids).intersection(synced_assets))
        unsynced = sorted(set(frame.delta_asset_ids) - synced_assets)
        metadata["fresh_asset_ids"] = tuple(fresh)
        metadata["book_fresh"] = not unsynced
        if unsynced:
            metadata["unsynced_assets"] = tuple(unsynced)
    return metadata


async def _literal_ping_loop(
    ws: aiohttp.ClientWebSocketResponse,
    stop: asyncio.Event,
    *,
    interval_seconds: float = 10.0,
) -> None:
    while not stop.is_set():
        try:
            await asyncio.wait_for(stop.wait(), timeout=interval_seconds)
        except TimeoutError:
            await ws.send_str("PING")


def _eligible_market(market: dict[str, Any]) -> bool:
    return (
        market.get("active") is True
        and market.get("closed") is not True
        and market.get("enableOrderBook") is True
        and market.get("acceptingOrders") is not False
    )


def _load_static_manifest(path: pathlib.Path) -> list[MarketSubscription]:
    try:
        payload = orjson.loads(path.read_bytes())
    except OSError as exc:
        raise ValueError(f"cannot read Polymarket manifest {path}: {exc}") from exc
    except orjson.JSONDecodeError as exc:
        raise ValueError(f"Polymarket manifest {path} is not valid JSON") from exc

    if not isinstance(payload, dict):
        raise ValueError("Polymarket manifest must be a JSON object")
    version = payload.get("version")
    if isinstance(version, bool) or not isinstance(version, int) or version != 1:
        raise ValueError("Polymarket manifest version must be integer 1")
    markets = payload.get("markets")
    if not isinstance(markets, list):
        raise ValueError("Polymarket manifest markets must be an array")
    if not markets:
        raise ValueError("Polymarket manifest markets must not be empty")

    subscriptions: list[MarketSubscription] = []
    market_ids: set[str] = set()
    all_asset_ids: set[str] = set()
    for index, market in enumerate(markets):
        if not isinstance(market, dict):
            raise ValueError(f"Polymarket manifest market {index} must be an object")
        market_id = market.get("market_id")
        if not isinstance(market_id, str) or not market_id or market_id != market_id.strip():
            raise ValueError(f"Polymarket manifest market {index} has an invalid market_id")
        if market_id in market_ids:
            raise ValueError(f"Polymarket manifest has duplicate market_id {market_id!r}")

        raw_asset_ids = market.get("asset_ids")
        if not isinstance(raw_asset_ids, list) or len(raw_asset_ids) != 2:
            raise ValueError(
                f"Polymarket manifest market {market_id!r} must contain exactly 2 asset_ids"
            )
        asset_ids: list[str] = []
        local_asset_ids: set[str] = set()
        for raw_asset_id in raw_asset_ids:
            if (
                not isinstance(raw_asset_id, str)
                or not raw_asset_id
                or raw_asset_id != raw_asset_id.strip()
            ):
                raise ValueError(
                    f"Polymarket manifest market {market_id!r} has an invalid asset_id"
                )
            if raw_asset_id in local_asset_ids:
                raise ValueError(
                    f"Polymarket manifest market {market_id!r} has duplicate asset_id "
                    f"{raw_asset_id!r}"
                )
            if raw_asset_id in all_asset_ids:
                raise ValueError(
                    f"Polymarket manifest asset_id {raw_asset_id!r} appears in multiple markets"
                )
            local_asset_ids.add(raw_asset_id)
            all_asset_ids.add(raw_asset_id)
            asset_ids.append(raw_asset_id)

        metadata = market.get("metadata", {})
        if not isinstance(metadata, dict):
            raise ValueError(f"Polymarket manifest market {market_id!r} metadata must be an object")
        market_ids.add(market_id)
        subscriptions.append(
            MarketSubscription(
                venue="polymarket",
                market_id=market_id,
                asset_ids=tuple(asset_ids),
                metadata=dict(metadata),
            )
        )
    return subscriptions


class PolymarketAdapter(VenueAdapter):
    name = "polymarket"

    def __init__(
        self,
        *,
        gamma_url: str = "https://gamma-api.polymarket.com",
        websocket_url: str = "wss://ws-subscriptions-clob.polymarket.com/ws/market",
        assets_per_connection: int = 500,
        refresh_seconds: float = 60,
        rest_requests_per_second: float = 5,
        crypto_only: bool = False,
        market_allowlist: Mapping[str, Collection[str]] | None = None,
        max_markets_per_venue: int = 500,
        allow_unbounded_markets: bool = False,
        shard_count: int = 1,
        shard_index: int = 0,
        manifest_path: pathlib.Path | None = None,
    ) -> None:
        if assets_per_connection <= 0:
            raise ValueError("assets_per_connection must be positive")
        if refresh_seconds <= 0:
            raise ValueError("refresh_seconds must be positive")
        self.gamma_url = gamma_url.rstrip("/")
        self.websocket_url = websocket_url
        self.assets_per_connection = assets_per_connection
        self.refresh_seconds = refresh_seconds
        self.crypto_only = crypto_only
        self.market_allowlist = market_allowlist
        self.max_markets_per_venue = max_markets_per_venue
        self.allow_unbounded_markets = allow_unbounded_markets
        self.shard_count = shard_count
        self.shard_index = shard_index
        self.manifest_path = (
            pathlib.Path(manifest_path).expanduser().resolve()
            if manifest_path is not None
            else None
        )
        self.http = RateLimitedHttpClient(requests_per_second=rest_requests_per_second)
        self._session: aiohttp.ClientSession | None = None

    async def _discover_gamma(self) -> list[MarketSubscription]:
        subscriptions: dict[str, MarketSubscription] = {}
        cursor: str | None = None
        seen_cursors: set[str] = set()

        while True:
            params: dict[str, Any] = {"closed": "false", "limit": 500}
            if cursor:
                params["after_cursor"] = cursor
            page = await self.http.get_json(
                f"{self.gamma_url}/events/keyset",
                params=params,
            )
            if not isinstance(page, dict) or not isinstance(page.get("events"), list):
                raise RuntimeError("Polymarket Gamma returned an invalid keyset event page")

            for event in page["events"]:
                if not isinstance(event, dict):
                    continue
                markets = event.get("markets")
                if not isinstance(markets, list):
                    continue
                for market in markets:
                    if not isinstance(market, dict) or not _eligible_market(market):
                        continue
                    if self.crypto_only and not self._is_crypto_market(market, event):
                        continue
                    asset_ids = tuple(dict.fromkeys(_json_list(market.get("clobTokenIds"))))
                    market_id = _string(market.get("conditionId") or market.get("id"))
                    if not market_id or not asset_ids:
                        continue
                    subscriptions[market_id] = MarketSubscription(
                        venue=self.name,
                        market_id=market_id,
                        asset_ids=asset_ids,
                        metadata={
                            "question": _string(market.get("question")),
                            "slug": _string(market.get("slug")),
                            "event_id": _string(event.get("id")),
                            "event_slug": _string(event.get("slug")),
                            "neg_risk": market.get("negRisk"),
                            "seconds_delay": market.get("secondsDelay"),
                            "tick_size": market.get("orderPriceMinTickSize"),
                            "minimum_size": market.get("orderMinSize"),
                        },
                    )

            next_cursor = _string(page.get("next_cursor"))
            if not next_cursor:
                break
            if next_cursor in seen_cursors:
                raise RuntimeError("Polymarket Gamma repeated a keyset cursor")
            seen_cursors.add(next_cursor)
            cursor = next_cursor

        return [subscriptions[key] for key in sorted(subscriptions)]

    async def discover(self) -> list[MarketSubscription]:
        candidates = (
            _load_static_manifest(self.manifest_path)
            if self.manifest_path is not None
            else await self._discover_gamma()
        )
        return list(
            select_markets(
                self.name,
                candidates,
                identifier=lambda subscription: subscription.market_id,
                allowlist=self.market_allowlist,
                max_markets=self.max_markets_per_venue,
                allow_unbounded=self.allow_unbounded_markets,
                shard_count=self.shard_count,
                shard_index=self.shard_index,
            )
        )

    @staticmethod
    def _is_crypto_market(market: dict[str, Any], event: dict[str, Any] | None = None) -> bool:
        values: list[Any] = []
        for source in (market, event or {}):
            values.extend(
                source.get(field, "")
                for field in ("question", "title", "description", "slug", "category")
            )
            tags = source.get("tags")
            if isinstance(tags, list):
                for tag in tags:
                    if isinstance(tag, dict):
                        values.extend((tag.get("label", ""), tag.get("slug", "")))
                    else:
                        values.append(tag)
        text = " ".join(str(value) for value in values).lower()
        markers = (
            "bitcoin",
            "btc",
            "ethereum",
            "eth",
            "crypto",
            "solana",
            "sol ",
            "xrp",
            "token",
            "blockchain",
        )
        return any(marker in text for marker in markers)

    async def run(self, emit: EventEmitter, stop: asyncio.Event) -> None:
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=None, sock_connect=20, sock_read=None)
        )
        tasks: list[asyncio.Task[None]] = []
        current_assets: tuple[str, ...] = ()
        try:
            while not stop.is_set():
                try:
                    subscriptions = await self.discover()
                    shards = _safe_market_shards(subscriptions, self.assets_per_connection)
                    assets = tuple(sorted(asset for shard in shards for asset in shard))
                    if not assets:
                        raise RuntimeError("Polymarket discovery returned no subscribable assets")
                except Exception as exc:
                    if not tasks:
                        raise
                    logger.warning("Polymarket discovery refresh failed: %r", exc)
                else:
                    if assets != current_assets:
                        await self._cancel_connections(tasks)
                        tasks = [
                            asyncio.create_task(
                                self._run_connection(
                                    shard,
                                    emit,
                                    stop,
                                    shard_index=index,
                                    custom_feature_enabled=index == 0,
                                )
                            )
                            for index, shard in enumerate(shards)
                        ]
                        current_assets = assets
                        logger.info(
                            "Polymarket subscribed to %d assets across %d shards",
                            len(assets),
                            len(shards),
                        )
                try:
                    await asyncio.wait_for(stop.wait(), timeout=self.refresh_seconds)
                except TimeoutError:
                    pass
        finally:
            await self._cancel_connections(tasks)

    @staticmethod
    async def _cancel_connections(tasks: list[asyncio.Task[None]]) -> None:
        for task in tasks:
            task.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
        for result in results:
            if isinstance(result, BaseException) and not isinstance(result, asyncio.CancelledError):
                logger.warning("Polymarket connection ended: %r", result)

    async def _run_connection(
        self,
        asset_ids: list[str],
        emit: EventEmitter,
        stop: asyncio.Event,
        *,
        shard_index: int = 0,
        custom_feature_enabled: bool = False,
    ) -> None:
        assert self._session is not None
        backoff = ExponentialBackoff()
        while not stop.is_set():
            connection_id = uuid.uuid4().hex
            synced_assets: set[str] = set()
            frame_number = 0
            ping_task: asyncio.Task[None] | None = None
            try:
                async with self._session.ws_connect(
                    self.websocket_url,
                    heartbeat=None,
                    receive_timeout=35,
                    max_msg_size=32 * 1024 * 1024,
                ) as ws:
                    await ws.send_json(
                        {
                            "assets_ids": asset_ids,
                            "type": "market",
                            "custom_feature_enabled": custom_feature_enabled,
                        }
                    )
                    ping_task = asyncio.create_task(_literal_ping_loop(ws, stop))
                    async for message in ws:
                        received_wall_ns = time.time_ns()
                        received_mono_ns = time.monotonic_ns()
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

                        frame_number += 1
                        frame = _frame_metadata(payload)
                        metadata = _freshness_metadata(frame, synced_assets)
                        metadata.update(
                            {
                                "subscription_assets": len(asset_ids),
                                "shard_index": shard_index,
                                "local_frame_number": frame_number,
                            }
                        )
                        await emit(
                            RawMarketEvent(
                                venue=self.name,
                                kind=frame.kind,
                                received_wall_ns=received_wall_ns,
                                received_mono_ns=received_mono_ns,
                                connection_id=connection_id,
                                payload=payload,
                                market_id=frame.market_id,
                                asset_id=frame.asset_id,
                                venue_ts_ns=frame.venue_ts_ns,
                                metadata=metadata,
                            )
                        )
                        backoff.reset()
            except asyncio.CancelledError:
                raise
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                logger.warning("Polymarket WebSocket reconnect after %r", exc)
            finally:
                if ping_task is not None:
                    ping_task.cancel()
                    await asyncio.gather(ping_task, return_exceptions=True)

            try:
                await asyncio.wait_for(stop.wait(), timeout=backoff.next_delay())
            except TimeoutError:
                pass

    async def close(self) -> None:
        await self.http.close()
        if self._session is not None:
            with contextlib.suppress(Exception):
                await self._session.close()
