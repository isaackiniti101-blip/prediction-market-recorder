from __future__ import annotations

import asyncio
import contextlib
import logging
import time
import uuid
from collections.abc import Collection, Mapping
from typing import Any

import orjson
import socketio

from ..http import RateLimitedHttpClient
from ..models import EventKind, RawMarketEvent
from ..selection import select_markets
from .base import EventEmitter, VenueAdapter

logger = logging.getLogger(__name__)


def _flatten_slugs(value: Any) -> set[str]:
    result: set[str] = set()
    if isinstance(value, list):
        for item in value:
            result.update(_flatten_slugs(item))
    elif isinstance(value, dict):
        market_type = str(value.get("type") or value.get("tradeType") or "").lower()
        slug = value.get("slug") or value.get("marketSlug")
        children = value.get("markets")
        is_group = isinstance(children, list)
        if slug and not is_group and "amm" not in market_type:
            result.add(str(slug))
        for key in ("markets", "data", "items", "children"):
            if key in value:
                result.update(_flatten_slugs(value[key]))
    elif isinstance(value, str):
        result.add(value)
    return result


def _flatten_active_clob_slugs(value: Any) -> set[str]:
    """Extract only leaves explicitly identified as CLOB markets."""

    result: set[str] = set()
    if isinstance(value, list):
        for item in value:
            result.update(_flatten_active_clob_slugs(item))
    elif isinstance(value, dict):
        market_type = str(value.get("tradeType") or value.get("type") or "").lower()
        slug = value.get("slug") or value.get("marketSlug")
        if slug is not None and market_type == "clob":
            result.add(str(slug))
        for key in ("markets", "data", "items", "children"):
            if key in value:
                result.update(_flatten_active_clob_slugs(value[key]))
    return result


def _limitless_metadata(data: Any) -> tuple[EventKind, str | None, int | None]:
    """Validate a documented full-book payload without inventing a sequence."""

    if not isinstance(data, dict):
        return EventKind.UNKNOWN, None, None
    slug = data.get("marketSlug")
    market_id = str(slug) if slug is not None else None
    orderbook = data.get("orderbook")
    if (
        market_id is None
        or not isinstance(orderbook, dict)
        or not isinstance(orderbook.get("bids"), list)
        or not isinstance(orderbook.get("asks"), list)
    ):
        return EventKind.UNKNOWN, market_id, None
    timestamp = data.get("timestamp")
    venue_ts_ns = _iso_to_ns(str(timestamp)) if timestamp is not None else None
    return EventKind.BOOK_SNAPSHOT, market_id, venue_ts_ns


class LimitlessAdapter(VenueAdapter):
    name = "limitless"

    def __init__(
        self,
        *,
        api_url: str = "https://api.limitless.exchange",
        websocket_url: str = "wss://ws.limitless.exchange",
        discovery_seconds: float = 60,
        snapshot_requests_per_second: float = 2,
        market_allowlist: Mapping[str, Collection[str]] | None = None,
        max_markets_per_venue: int = 500,
        allow_unbounded_markets: bool = False,
        shard_count: int = 1,
        shard_index: int = 0,
    ) -> None:
        self.api_url = api_url.rstrip("/")
        self.websocket_url = websocket_url
        self.discovery_seconds = discovery_seconds
        self.market_allowlist = market_allowlist
        self.max_markets_per_venue = max_markets_per_venue
        self.allow_unbounded_markets = allow_unbounded_markets
        self.shard_count = shard_count
        self.shard_index = shard_index
        self.http = RateLimitedHttpClient(requests_per_second=snapshot_requests_per_second)
        self.sio = socketio.AsyncClient(
            reconnection=True,
            reconnection_attempts=0,
            reconnection_delay=1,
            reconnection_delay_max=30,
            randomization_factor=0.3,
            logger=False,
            engineio_logger=False,
        )
        self._emit: EventEmitter | None = None
        self._stop: asyncio.Event | None = None
        self._slugs: set[str] = set()
        self._connection_id = ""
        self._snapshot_tasks: set[asyncio.Task[None]] = set()
        self._register_handlers()

    def _register_handlers(self) -> None:
        @self.sio.event(namespace="/markets")
        async def connect() -> None:
            self._connection_id = uuid.uuid4().hex
            # Namespace connect fires before AsyncClient.connected becomes true.
            await self._replace_subscription(force=True)
            self._spawn_snapshot_all(self._slugs)

        @self.sio.event(namespace="/markets")
        async def disconnect() -> None:
            logger.warning("Limitless Socket.IO disconnected; books are stale until recovery")
            for task in tuple(self._snapshot_tasks):
                task.cancel()

        @self.sio.on("orderbookUpdate", namespace="/markets")
        async def orderbook_update(data: Any) -> None:
            if self._emit is None:
                return
            wall_ns = time.time_ns()
            mono_ns = time.monotonic_ns()
            payload = orjson.dumps(data)
            kind, market_id, venue_ts_ns = _limitless_metadata(data)
            await self._emit(
                RawMarketEvent(
                    venue=self.name,
                    kind=kind,
                    received_wall_ns=wall_ns,
                    received_mono_ns=mono_ns,
                    connection_id=self._connection_id,
                    payload=payload,
                    market_id=market_id,
                    venue_ts_ns=venue_ts_ns,
                    metadata={
                        "transport": "socket.io",
                        "source": "websocket",
                        "full_replacement": kind == EventKind.BOOK_SNAPSHOT,
                        "sequence_available": False,
                    },
                )
            )

        @self.sio.on("exception", namespace="/markets")
        async def exception(data: Any) -> None:
            logger.error("Limitless Socket.IO exception: %r", data)
            if self._emit is not None:
                await self._emit(
                    RawMarketEvent(
                        venue=self.name,
                        kind=EventKind.CONTROL,
                        received_wall_ns=time.time_ns(),
                        received_mono_ns=time.monotonic_ns(),
                        connection_id=self._connection_id,
                        payload=orjson.dumps(data),
                        metadata={"transport": "socket.io", "event": "exception"},
                    )
                )

    async def discover(self) -> set[str]:
        page = 1
        # The production endpoint rejects page sizes above 25.
        limit = 25
        result: set[str] = set()
        while True:
            payload = await self.http.get_json(
                f"{self.api_url}/markets/active",
                params={"page": page, "limit": limit},
            )
            if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
                raise RuntimeError("Limitless active-market discovery returned an invalid page")
            data = payload["data"]
            result.update(_flatten_active_clob_slugs(data))
            total = payload.get("totalMarketsCount")
            if not data or len(data) < limit:
                break
            if isinstance(total, int) and page * limit >= total:
                break
            page += 1
        return set(
            select_markets(
                self.name,
                result,
                identifier=lambda slug: slug,
                allowlist=self.market_allowlist,
                max_markets=self.max_markets_per_venue,
                allow_unbounded=self.allow_unbounded_markets,
                shard_count=self.shard_count,
                shard_index=self.shard_index,
            )
        )

    async def _replace_subscription(self, *, force: bool = False) -> None:
        if self._slugs and (force or self.sio.connected):
            await self.sio.emit(
                "subscribe_market_prices",
                {"marketSlugs": sorted(self._slugs)},
                namespace="/markets",
            )

    async def _snapshot(self, slug: str) -> None:
        if self._emit is None:
            return
        started_ns = time.time_ns()
        try:
            payload = await self.http.get_json(f"{self.api_url}/markets/{slug}/orderbook")
        except Exception as exc:
            logger.warning("Limitless snapshot failed for %s: %r", slug, exc)
            return
        received_ns = time.time_ns()
        await self._emit(
            RawMarketEvent(
                venue=self.name,
                kind=EventKind.BOOK_SNAPSHOT,
                received_wall_ns=received_ns,
                received_mono_ns=time.monotonic_ns(),
                connection_id=self._connection_id or "rest-bootstrap",
                payload=orjson.dumps(payload),
                market_id=slug,
                metadata={
                    "source": "rest_snapshot",
                    "request_started_ns": started_ns,
                    "request_finished_ns": received_ns,
                    "full_replacement": True,
                    "sequence_available": False,
                },
            )
        )

    async def _snapshot_all(self, slugs: set[str]) -> None:
        queue: asyncio.Queue[str] = asyncio.Queue()
        for slug in slugs:
            queue.put_nowait(slug)

        async def worker() -> None:
            while not queue.empty():
                try:
                    slug = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                try:
                    await self._snapshot(slug)
                finally:
                    queue.task_done()

        workers = [asyncio.create_task(worker()) for _ in range(min(4, len(slugs)))]
        await asyncio.gather(*workers)

    def _spawn_snapshot_all(self, slugs: set[str]) -> None:
        if not slugs:
            return
        task = asyncio.create_task(self._snapshot_all(set(slugs)))
        self._snapshot_tasks.add(task)
        task.add_done_callback(self._snapshot_tasks.discard)

    async def _discovery_loop(self, stop: asyncio.Event) -> None:
        while not stop.is_set():
            try:
                discovered = await self.discover()
                if discovered and discovered != self._slugs:
                    added = discovered - self._slugs
                    self._slugs = discovered
                    await self._replace_subscription()
                    if added:
                        self._spawn_snapshot_all(added)
            except Exception as exc:
                logger.warning("Limitless discovery refresh failed: %r", exc)
            try:
                await asyncio.wait_for(stop.wait(), timeout=self.discovery_seconds)
            except TimeoutError:
                pass

    async def run(self, emit: EventEmitter, stop: asyncio.Event) -> None:
        self._emit = emit
        self._stop = stop
        self._slugs = await self.discover()
        if not self._slugs:
            raise RuntimeError("Limitless discovery returned no market slugs")
        await self.sio.connect(
            self.websocket_url,
            namespaces=["/markets"],
            transports=["websocket"],
            wait_timeout=20,
        )
        discovery_task = asyncio.create_task(self._discovery_loop(stop))
        try:
            await stop.wait()
        finally:
            discovery_task.cancel()
            for task in self._snapshot_tasks:
                task.cancel()
            await asyncio.gather(discovery_task, *self._snapshot_tasks, return_exceptions=True)
            if self.sio.connected:
                await self.sio.disconnect()

    async def close(self) -> None:
        for task in self._snapshot_tasks:
            task.cancel()
        if self._snapshot_tasks:
            await asyncio.gather(*self._snapshot_tasks, return_exceptions=True)
        if self.sio.connected:
            with contextlib.suppress(Exception):
                await self.sio.disconnect()
        await self.http.close()


def _iso_to_ns(value: str) -> int | None:
    import datetime as dt

    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
        return int(parsed.timestamp() * 1_000_000_000)
    except (ValueError, OverflowError, OSError):
        return None
