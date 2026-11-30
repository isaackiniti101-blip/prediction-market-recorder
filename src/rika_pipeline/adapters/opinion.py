from __future__ import annotations

import asyncio
import contextlib
import logging
import time
import uuid
from collections.abc import Collection, Iterable, Mapping
from typing import Any

import aiohttp
import orjson

from ..backoff import ExponentialBackoff
from ..http import RateLimitedHttpClient
from ..models import EventKind, MarketSubscription, RawMarketEvent
from ..selection import select_markets
from .base import EventEmitter, VenueAdapter

logger = logging.getLogger(__name__)

_UNVERIFIED_REASON = "opinion_depth_has_no_sequence_or_documented_absolute_delta_delete_semantics"


def _string(value: Any) -> str | None:
    return None if value is None else str(value)


def _wire_market_id(value: str) -> int | str:
    try:
        return int(value)
    except ValueError:
        return value


def _result(payload: Any) -> Any:
    if not isinstance(payload, dict):
        raise RuntimeError("Opinion returned a non-object response")
    if payload.get("code", 0) not in (0, None):
        raise RuntimeError(f"Opinion returned API code {payload.get('code')!r}")
    return payload.get("result", payload)


def _event_metadata(payload: bytes) -> tuple[EventKind, str | None, str | None]:
    try:
        decoded = orjson.loads(payload)
        if not isinstance(decoded, dict):
            return EventKind.UNKNOWN, None, None
        message_type = str(decoded.get("msgType") or decoded.get("channel") or "")
        kind = {
            "market.depth.diff": EventKind.BOOK_DELTA,
            "market.last.trade": EventKind.TRADE,
            "market.last.price": EventKind.TRADE,
            "HEARTBEAT": EventKind.HEARTBEAT,
            "heartbeat": EventKind.HEARTBEAT,
        }.get(message_type, EventKind.CONTROL if decoded.get("action") else EventKind.UNKNOWN)
        return kind, _string(decoded.get("marketId")), _string(decoded.get("tokenId"))
    except (orjson.JSONDecodeError, TypeError, ValueError):
        return EventKind.UNKNOWN, None, None


class OpinionAdapter(VenueAdapter):
    """Raw Opinion depth recorder.

    Opinion does not publish sequence numbers, snapshot cursors, checksums, or
    complete delta semantics. Events from this adapter intentionally carry
    ``integrity=unverified`` and are not normalized into an authoritative book.
    """

    name = "opinion"

    def __init__(
        self,
        api_key: str,
        *,
        api_url: str = "https://openapi.opinion.trade/openapi",
        websocket_url: str = "wss://ws.opinion.trade",
        refresh_seconds: float = 900,
        rest_requests_per_second: float = 12,
        heartbeat_seconds: float = 30,
        subscriptions_per_second: float = 10,
        snapshot_concurrency: int = 4,
        market_allowlist: Mapping[str, Collection[str]] | None = None,
        max_markets_per_venue: int = 500,
        allow_unbounded_markets: bool = False,
        shard_count: int = 1,
        shard_index: int = 0,
    ) -> None:
        if not api_key:
            raise ValueError("Opinion requires OPINION_API_KEY")
        if heartbeat_seconds <= 0:
            raise ValueError("heartbeat_seconds must be positive")
        if subscriptions_per_second <= 0:
            raise ValueError("subscriptions_per_second must be positive")
        if snapshot_concurrency <= 0:
            raise ValueError("snapshot_concurrency must be positive")
        self.api_key = api_key
        self.api_url = api_url.rstrip("/")
        # Keep the key separate from this URL so repr/logging cannot expose it.
        self.websocket_url = websocket_url.split("?", 1)[0]
        self.refresh_seconds = refresh_seconds
        self.heartbeat_seconds = heartbeat_seconds
        self.subscriptions_per_second = subscriptions_per_second
        self.snapshot_concurrency = snapshot_concurrency
        self.market_allowlist = market_allowlist
        self.max_markets_per_venue = max_markets_per_venue
        self.allow_unbounded_markets = allow_unbounded_markets
        self.shard_count = shard_count
        self.shard_index = shard_index
        self.http = RateLimitedHttpClient(
            requests_per_second=rest_requests_per_second,
            headers={"apikey": api_key},
        )
        self._session: aiohttp.ClientSession | None = None
        self._epoch = 0

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}(api_url={self.api_url!r}, "
            f"websocket_url={self.websocket_url!r}, api_key='<redacted>')"
        )

    def _next_epoch(self) -> int:
        self._epoch += 1
        return self._epoch

    async def discover(self) -> list[MarketSubscription]:
        subscriptions: dict[str, MarketSubscription] = {}
        page = 1
        limit = 20
        seen_roots: set[str] = set()

        while True:
            payload = await self.http.get_json(
                f"{self.api_url}/market",
                params={
                    "status": "activated",
                    "marketType": 2,
                    "page": page,
                    "limit": limit,
                },
            )
            result = _result(payload)
            if not isinstance(result, dict):
                raise RuntimeError("Opinion market response has no result object")
            items = result.get("list", [])
            if not isinstance(items, list):
                raise RuntimeError("Opinion market response list is not an array")

            for root in items:
                if not isinstance(root, dict):
                    continue
                root_id = _string(root.get("marketId"))
                if root_id:
                    seen_roots.add(root_id)
                market_type = root.get("marketType", 0)
                if market_type in (1, "1"):
                    children = root.get("childMarkets")
                    if not isinstance(children, list) or not children:
                        children = await self._categorical_children(root_id)
                    for child in children:
                        subscription = self._subscription(child, root=root)
                        if subscription is not None:
                            subscriptions[subscription.market_id] = subscription
                else:
                    subscription = self._subscription(root)
                    if subscription is not None:
                        subscriptions[subscription.market_id] = subscription

            total = result.get("total")
            if not items or len(items) < limit:
                break
            if isinstance(total, int) and len(seen_roots) >= total:
                break
            page += 1

        candidates = sorted(subscriptions.values(), key=lambda item: item.market_id)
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

    async def _categorical_children(self, root_id: str | None) -> list[Any]:
        if root_id is None:
            return []
        payload = await self.http.get_json(f"{self.api_url}/market/categorical/{root_id}")
        result = _result(payload)
        if isinstance(result, dict) and isinstance(result.get("data"), dict):
            result = result["data"]
        children = result.get("childMarkets", []) if isinstance(result, dict) else []
        return children if isinstance(children, list) else []

    def _subscription(
        self,
        market: Any,
        *,
        root: dict[str, Any] | None = None,
    ) -> MarketSubscription | None:
        if not isinstance(market, dict):
            return None
        market_id = _string(market.get("marketId"))
        yes_token = _string(market.get("yesTokenId"))
        no_token = _string(market.get("noTokenId"))
        if not market_id or not yes_token or not no_token:
            return None
        root_id = _string(root.get("marketId")) if root else None
        title = market.get("marketTitle") or (root or {}).get("marketTitle")
        return MarketSubscription(
            venue=self.name,
            market_id=market_id,
            asset_ids=(yes_token, no_token),
            metadata={
                "root_market_id": root_id,
                "title": _string(title),
                "yes_token_id": yes_token,
                "no_token_id": no_token,
                "integrity": "unverified",
                "integrity_reason": _UNVERIFIED_REASON,
            },
        )

    async def _snapshot_token(
        self,
        subscription: MarketSubscription,
        token_id: str,
        emit: EventEmitter,
        connection_id: str,
        epoch: int,
    ) -> None:
        started_wall_ns = time.time_ns()
        started_mono_ns = time.monotonic_ns()
        try:
            payload = await self.http.get_json(
                f"{self.api_url}/token/orderbook",
                params={"token_id": token_id},
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # Log only the exception class: aiohttp request details may contain
            # authentication headers.
            logger.warning(
                "Opinion snapshot failed for market %s (%s)",
                subscription.market_id,
                type(exc).__name__,
            )
            return

        finished_wall_ns = time.time_ns()
        finished_mono_ns = time.monotonic_ns()
        result = _result(payload)
        venue_ts_ns: int | None = None
        if isinstance(result, dict) and result.get("timestamp") is not None:
            try:
                venue_ts_ns = int(result["timestamp"]) * 1_000_000
            except (TypeError, ValueError, OverflowError):
                pass
        outcome = self._outcome_for_token(subscription, token_id)
        await emit(
            RawMarketEvent(
                venue=self.name,
                kind=EventKind.BOOK_SNAPSHOT,
                received_wall_ns=finished_wall_ns,
                received_mono_ns=finished_mono_ns,
                connection_id=connection_id,
                payload=orjson.dumps(payload),
                market_id=subscription.market_id,
                asset_id=token_id,
                venue_ts_ns=venue_ts_ns,
                metadata={
                    "source": "rest_snapshot",
                    "connection_epoch": epoch,
                    "root_market_id": subscription.metadata.get("root_market_id"),
                    "outcome": outcome,
                    "request_started_wall_ns": started_wall_ns,
                    "request_finished_wall_ns": finished_wall_ns,
                    "request_started_mono_ns": started_mono_ns,
                    "request_finished_mono_ns": finished_mono_ns,
                    "full_replacement": True,
                    "snapshot_atomic_with_websocket": False,
                    "integrity": "unverified",
                    "integrity_reason": _UNVERIFIED_REASON,
                },
            )
        )

    @staticmethod
    def _outcome_for_token(subscription: MarketSubscription, token_id: str) -> str:
        if token_id == subscription.metadata.get("yes_token_id"):
            return "yes"
        if token_id == subscription.metadata.get("no_token_id"):
            return "no"
        return "unknown"

    async def _snapshot_all(
        self,
        subscriptions: Iterable[MarketSubscription],
        emit: EventEmitter,
        connection_id: str,
        epoch: int,
    ) -> None:
        queue: asyncio.Queue[tuple[MarketSubscription, str]] = asyncio.Queue()
        for subscription in subscriptions:
            for token_id in subscription.asset_ids:
                queue.put_nowait((subscription, token_id))

        async def worker() -> None:
            while True:
                try:
                    subscription, token_id = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                try:
                    await self._snapshot_token(subscription, token_id, emit, connection_id, epoch)
                finally:
                    queue.task_done()

        worker_count = min(self.snapshot_concurrency, queue.qsize())
        await asyncio.gather(*(worker() for _ in range(worker_count)))

    async def _send_subscriptions(
        self,
        ws: aiohttp.ClientWebSocketResponse,
        subscriptions: Iterable[MarketSubscription],
    ) -> None:
        delay = 1 / self.subscriptions_per_second
        values = list(subscriptions)
        for index, subscription in enumerate(values):
            await ws.send_json(
                {
                    "action": "SUBSCRIBE",
                    "channel": "market.depth.diff",
                    "marketId": _wire_market_id(subscription.market_id),
                }
            )
            if index + 1 < len(values):
                await asyncio.sleep(delay)

    async def _heartbeat(
        self,
        ws: aiohttp.ClientWebSocketResponse,
        stop: asyncio.Event,
    ) -> None:
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=self.heartbeat_seconds)
            except TimeoutError:
                await ws.send_json({"action": "HEARTBEAT"})

    async def _emit_control(
        self,
        emit: EventEmitter,
        *,
        event: str,
        connection_id: str,
        epoch: int,
        market_count: int,
        reason: str | None = None,
    ) -> None:
        wall_ns = time.time_ns()
        payload: dict[str, Any] = {
            "event": event,
            "connectionEpoch": epoch,
            "marketCount": market_count,
        }
        if reason is not None:
            payload["reason"] = reason
        await emit(
            RawMarketEvent(
                venue=self.name,
                kind=EventKind.CONTROL,
                received_wall_ns=wall_ns,
                received_mono_ns=time.monotonic_ns(),
                connection_id=connection_id,
                payload=orjson.dumps(payload),
                metadata={
                    "source": "collector_control",
                    "connection_epoch": epoch,
                    "integrity": "unverified",
                    "integrity_reason": _UNVERIFIED_REASON,
                },
            )
        )

    async def _connection_once(
        self,
        subscriptions: list[MarketSubscription],
        emit: EventEmitter,
        stop: asyncio.Event,
    ) -> None:
        assert self._session is not None
        epoch = self._next_epoch()
        connection_id = uuid.uuid4().hex
        end_reason = "remote_close"
        try:
            # Passing params separately prevents the credential from becoming
            # part of adapter state, repr output, or our log messages.
            async with self._session.ws_connect(
                self.websocket_url,
                params={"apikey": self.api_key},
                heartbeat=None,
                receive_timeout=self.heartbeat_seconds * 3,
                max_msg_size=32 * 1024 * 1024,
            ) as ws:
                await self._emit_control(
                    emit,
                    event="connection_epoch_started",
                    connection_id=connection_id,
                    epoch=epoch,
                    market_count=len(subscriptions),
                )
                await self._send_subscriptions(ws, subscriptions)
                heartbeat_task = asyncio.create_task(self._heartbeat(ws, stop))
                snapshot_task = asyncio.create_task(
                    self._snapshot_all(subscriptions, emit, connection_id, epoch)
                )
                try:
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
                        kind, market_id, token_id = _event_metadata(payload)
                        await emit(
                            RawMarketEvent(
                                venue=self.name,
                                kind=kind,
                                received_wall_ns=received_wall_ns,
                                received_mono_ns=received_mono_ns,
                                connection_id=connection_id,
                                payload=payload,
                                market_id=market_id,
                                asset_id=token_id,
                                venue_ts_ns=None,
                                sequence=None,
                                metadata={
                                    "source": "websocket",
                                    "connection_epoch": epoch,
                                    "sequence_available": False,
                                    "venue_timestamp_available": False,
                                    "delta_semantics": "undocumented",
                                    "integrity": "unverified",
                                    "integrity_reason": _UNVERIFIED_REASON,
                                },
                            )
                        )
                finally:
                    heartbeat_task.cancel()
                    snapshot_task.cancel()
                    await asyncio.gather(heartbeat_task, snapshot_task, return_exceptions=True)
        except asyncio.CancelledError:
            end_reason = "cancelled"
            raise
        except Exception as exc:
            end_reason = type(exc).__name__
            raise
        finally:
            if end_reason != "cancelled":
                await self._emit_control(
                    emit,
                    event="connection_epoch_ended",
                    connection_id=connection_id,
                    epoch=epoch,
                    market_count=len(subscriptions),
                    reason=end_reason,
                )

    async def _connection_loop(
        self,
        subscriptions: list[MarketSubscription],
        emit: EventEmitter,
        stop: asyncio.Event,
    ) -> None:
        backoff = ExponentialBackoff()
        while not stop.is_set():
            try:
                await self._connection_once(subscriptions, emit, stop)
                backoff.reset()
            except asyncio.CancelledError:
                raise
            except (aiohttp.ClientError, asyncio.TimeoutError, ConnectionError) as exc:
                # Do not render request info because it can contain the API key.
                logger.warning("Opinion WebSocket reconnect after %s", type(exc).__name__)
            try:
                await asyncio.wait_for(stop.wait(), timeout=backoff.next_delay())
            except TimeoutError:
                pass

    async def run(self, emit: EventEmitter, stop: asyncio.Event) -> None:
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(
                total=None,
                sock_connect=20,
                sock_read=None,
            )
        )
        discovery_backoff = ExponentialBackoff()
        while not stop.is_set():
            try:
                subscriptions = await self.discover()
                if not subscriptions:
                    raise RuntimeError("Opinion discovery returned no complete binary markets")
                discovery_backoff.reset()
                try:
                    await asyncio.wait_for(
                        self._connection_loop(subscriptions, emit, stop),
                        timeout=self.refresh_seconds,
                    )
                except TimeoutError:
                    logger.info("refreshing Opinion market universe")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("Opinion discovery/connection cycle failed: %s", type(exc).__name__)
                try:
                    await asyncio.wait_for(stop.wait(), timeout=discovery_backoff.next_delay())
                except TimeoutError:
                    pass

    async def close(self) -> None:
        await self.http.close()
        if self._session is not None:
            with contextlib.suppress(Exception):
                await self._session.close()


__all__ = ["OpinionAdapter"]
