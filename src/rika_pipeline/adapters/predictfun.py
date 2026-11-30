from __future__ import annotations

import asyncio
import contextlib
import logging
import time
import uuid
from collections.abc import Collection, Mapping
from typing import Any

import aiohttp
import orjson

from ..backoff import ExponentialBackoff
from ..http import RateLimitedHttpClient
from ..models import EventKind, RawMarketEvent
from ..selection import select_markets
from .base import EventEmitter, VenueAdapter

logger = logging.getLogger(__name__)


class PredictFunAdapter(VenueAdapter):
    name = "predictfun"

    def __init__(
        self,
        api_key: str,
        *,
        api_url: str = "https://api.predict.fun",
        websocket_url: str = "wss://ws.predict.fun/ws",
        refresh_seconds: float = 900,
        rest_requests_per_minute: int = 180,
        subscriptions_per_second: float = 20,
        market_allowlist: Mapping[str, Collection[str]] | None = None,
        max_markets_per_venue: int = 500,
        allow_unbounded_markets: bool = False,
        shard_count: int = 1,
        shard_index: int = 0,
    ) -> None:
        if not api_key:
            raise ValueError("Predict.fun requires PREDICTFUN_API_KEY")
        if subscriptions_per_second <= 0:
            raise ValueError("subscriptions_per_second must be positive")
        self.api_key = api_key
        self.api_url = api_url.rstrip("/")
        self.websocket_url = websocket_url
        self.refresh_seconds = refresh_seconds
        self.subscriptions_per_second = subscriptions_per_second
        self.market_allowlist = market_allowlist
        self.max_markets_per_venue = max_markets_per_venue
        self.allow_unbounded_markets = allow_unbounded_markets
        self.shard_count = shard_count
        self.shard_index = shard_index
        self.http = RateLimitedHttpClient(
            requests_per_second=rest_requests_per_minute / 60,
            headers={"x-api-key": api_key},
        )
        self._session: aiohttp.ClientSession | None = None

    async def discover(self) -> list[str]:
        markets: list[str] = []
        cursor: str | None = None
        while True:
            params: dict[str, Any] = {"first": 100, "status": "OPEN"}
            if cursor:
                params["after"] = cursor
            payload = await self.http.get_json(f"{self.api_url}/v1/markets", params=params)
            result = payload.get("data", []) if isinstance(payload, dict) else []
            if isinstance(result, list):
                markets.extend(
                    str(item["id"])
                    for item in result
                    if isinstance(item, dict) and item.get("id") is not None
                )
            next_cursor = payload.get("cursor") if isinstance(payload, dict) else None
            if not next_cursor or next_cursor == cursor:
                break
            cursor = str(next_cursor)
        candidates = sorted(set(markets))
        return list(
            select_markets(
                self.name,
                candidates,
                identifier=lambda market_id: market_id,
                allowlist=self.market_allowlist,
                max_markets=self.max_markets_per_venue,
                allow_unbounded=self.allow_unbounded_markets,
                shard_count=self.shard_count,
                shard_index=self.shard_index,
            )
        )

    async def _snapshot(self, market_id: str, emit: EventEmitter, connection_id: str) -> None:
        started_ns = time.time_ns()
        try:
            payload = await self.http.get_json(f"{self.api_url}/v1/markets/{market_id}/orderbook")
        except Exception as exc:
            logger.warning("Predict.fun snapshot failed for %s: %r", market_id, exc)
            return
        finished_ns = time.time_ns()
        data = payload.get("data", payload) if isinstance(payload, dict) else payload
        kind, venue_ts_ns = _predict_book_data(data, expected_market_id=market_id)
        await emit(
            RawMarketEvent(
                venue=self.name,
                kind=kind,
                received_wall_ns=finished_ns,
                received_mono_ns=time.monotonic_ns(),
                connection_id=connection_id,
                payload=orjson.dumps(payload),
                market_id=market_id,
                venue_ts_ns=venue_ts_ns,
                metadata={
                    "source": "rest_snapshot",
                    "request_started_ns": started_ns,
                    "request_finished_ns": finished_ns,
                    "full_replacement": kind == EventKind.BOOK_SNAPSHOT,
                    "sequence_available": False,
                },
            )
        )

    async def run(self, emit: EventEmitter, stop: asyncio.Event) -> None:
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=None, sock_connect=20, sock_read=None),
            headers={"x-api-key": self.api_key},
        )
        while not stop.is_set():
            market_ids = await self.discover()
            if not market_ids:
                raise RuntimeError("Predict.fun discovery returned no open markets")
            try:
                await asyncio.wait_for(
                    self._connection(market_ids, emit, stop), timeout=self.refresh_seconds
                )
            except TimeoutError:
                logger.info("refreshing Predict.fun market universe")

    async def _connection(
        self,
        market_ids: list[str],
        emit: EventEmitter,
        stop: asyncio.Event,
    ) -> None:
        assert self._session is not None
        backoff = ExponentialBackoff()
        while not stop.is_set():
            connection_id = uuid.uuid4().hex
            seen_books: set[str] = set()
            pending_requests: dict[int, str] = {}
            active_topics: set[str] = set()
            try:
                async with self._session.ws_connect(
                    self.websocket_url,
                    heartbeat=None,
                    receive_timeout=35,
                    max_msg_size=32 * 1024 * 1024,
                ) as ws:
                    consumer_task = asyncio.create_task(
                        self._consume_messages(
                            ws,
                            emit,
                            connection_id,
                            seen_books,
                            pending_requests,
                            active_topics,
                        )
                    )
                    snapshot_task: asyncio.Task[None] | None = None
                    try:
                        request_id = 0
                        delay = 1 / self.subscriptions_per_second

                        async def subscribe(prefix: str) -> None:
                            nonlocal request_id
                            for market_id in market_ids:
                                if consumer_task.done():
                                    await consumer_task
                                    raise aiohttp.ClientConnectionError(
                                        "Predict.fun WebSocket closed during subscriptions"
                                    )
                                topic = f"{prefix}/{market_id}"
                                pending_requests[request_id] = topic
                                await ws.send_json(
                                    {
                                        "method": "subscribe",
                                        "requestId": request_id,
                                        "params": [topic],
                                    }
                                )
                                request_id += 1
                                await asyncio.sleep(delay)

                        # Get every depth stream live before lower-priority metadata topics.
                        await subscribe("predictOrderbook")
                        snapshot_task = asyncio.create_task(
                            self._snapshot_missing(market_ids, seen_books, emit, connection_id)
                        )
                        for prefix in (
                            "predictTradingStatus",
                            "predictMarketStatus",
                            "predictMarketChanged",
                        ):
                            await subscribe(prefix)
                        backoff.reset()
                        await consumer_task
                    finally:
                        consumer_task.cancel()
                        if snapshot_task is not None:
                            snapshot_task.cancel()
                        await asyncio.gather(
                            *(task for task in (consumer_task, snapshot_task) if task is not None),
                            return_exceptions=True,
                        )
            except asyncio.CancelledError:
                raise
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                logger.warning("Predict.fun WebSocket reconnect after %r", exc)
            try:
                await asyncio.wait_for(stop.wait(), timeout=backoff.next_delay())
            except TimeoutError:
                pass

    async def _consume_messages(
        self,
        ws: aiohttp.ClientWebSocketResponse,
        emit: EventEmitter,
        connection_id: str,
        seen_books: set[str],
        pending_requests: dict[int, str],
        active_topics: set[str],
    ) -> None:
        async for message in ws:
            wall_ns = time.time_ns()
            mono_ns = time.monotonic_ns()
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

            kind, market_id, venue_ts_ns, heartbeat = _predict_metadata(payload)
            if heartbeat is not None:
                # Liveness must not wait behind archival backpressure.
                await ws.send_json({"method": "heartbeat", "data": heartbeat})

            response = _subscription_response(payload)
            if response is not None:
                request_id, success, error = response
                topic = pending_requests.pop(request_id, None)
                if success and topic is not None:
                    active_topics.add(topic)
                elif not success:
                    logger.error(
                        "Predict.fun subscription rejected: topic=%s error=%s",
                        topic,
                        error,
                    )

            if kind == EventKind.BOOK_SNAPSHOT and market_id:
                seen_books.add(market_id)

            metadata: dict[str, Any] = {
                "source": "websocket",
                "full_replacement": kind == EventKind.BOOK_SNAPSHOT,
                "sequence_available": False,
            }
            if kind == EventKind.BOOK_SNAPSHOT:
                try:
                    decoded = orjson.loads(payload)
                    data = decoded.get("data") if isinstance(decoded, dict) else None
                    if isinstance(data, dict) and data.get("version") is not None:
                        metadata["payload_version"] = data["version"]
                except orjson.JSONDecodeError:
                    pass

            await emit(
                RawMarketEvent(
                    venue=self.name,
                    kind=kind,
                    received_wall_ns=wall_ns,
                    received_mono_ns=mono_ns,
                    connection_id=connection_id,
                    payload=payload,
                    market_id=market_id,
                    venue_ts_ns=venue_ts_ns,
                    metadata=metadata,
                )
            )

    async def _snapshot_missing(
        self,
        market_ids: list[str],
        seen_books: set[str],
        emit: EventEmitter,
        connection_id: str,
    ) -> None:
        await asyncio.sleep(2)
        for market_id in market_ids:
            if market_id not in seen_books:
                await self._snapshot(market_id, emit, connection_id)

    async def close(self) -> None:
        await self.http.close()
        if self._session is not None:
            with contextlib.suppress(Exception):
                await self._session.close()


def _milliseconds_to_ns(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        return int(value) * 1_000_000
    except (TypeError, ValueError, OverflowError):
        return None


def _predict_book_data(
    data: Any, *, expected_market_id: str | None = None
) -> tuple[EventKind, int | None]:
    if not isinstance(data, dict):
        return EventKind.UNKNOWN, None
    if not isinstance(data.get("asks"), list) or not isinstance(data.get("bids"), list):
        return EventKind.UNKNOWN, None
    data_market_id = data.get("marketId")
    if (
        expected_market_id is not None
        and data_market_id is not None
        and str(data_market_id) != expected_market_id
    ):
        return EventKind.UNKNOWN, None
    return EventKind.BOOK_SNAPSHOT, _milliseconds_to_ns(data.get("updateTimestampMs"))


def _subscription_response(payload: bytes) -> tuple[int, bool, Any] | None:
    try:
        message = orjson.loads(payload)
        if not isinstance(message, dict) or message.get("type") != "R":
            return None
        request_id = message.get("requestId")
        success = message.get("success")
        if isinstance(request_id, bool) or not isinstance(request_id, int):
            return None
        if not isinstance(success, bool):
            return None
        return request_id, success, message.get("error")
    except orjson.JSONDecodeError:
        return None


def _predict_metadata(
    payload: bytes,
) -> tuple[EventKind, str | None, int | None, int | None]:
    try:
        message = orjson.loads(payload)
        if not isinstance(message, dict):
            return EventKind.UNKNOWN, None, None, None
        if message.get("type") == "R":
            return EventKind.CONTROL, None, None, None
        if message.get("type") != "M":
            return EventKind.UNKNOWN, None, None, None

        topic_value = message.get("topic")
        if not isinstance(topic_value, str):
            return EventKind.UNKNOWN, None, None, None
        topic = topic_value
        data = message.get("data")
        if topic == "heartbeat":
            if isinstance(data, int) and not isinstance(data, bool):
                return EventKind.HEARTBEAT, None, None, data
            return EventKind.UNKNOWN, None, None, None

        market_id = topic.rsplit("/", 1)[-1] if "/" in topic else None
        if topic.startswith("predictOrderbook/"):
            kind, venue_ts_ns = _predict_book_data(data, expected_market_id=market_id)
            return kind, market_id, venue_ts_ns, None
        if topic.startswith("predictMarket") or topic.startswith("predictTrading"):
            venue_ts_ns = _milliseconds_to_ns(data.get("tsMs")) if isinstance(data, dict) else None
            return EventKind.MARKET_STATUS, market_id, venue_ts_ns, None
        return EventKind.UNKNOWN, market_id, None, None
    except (orjson.JSONDecodeError, TypeError, ValueError, OverflowError):
        return EventKind.UNKNOWN, None, None, None
