from __future__ import annotations

import asyncio
import contextlib
import logging
import time
import uuid
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from typing import Any

import aiohttp
import orjson

from ..backoff import ExponentialBackoff
from ..http import RateLimitedHttpClient
from ..models import EventKind, RawMarketEvent
from ..selection import select_markets
from .base import EventEmitter, VenueAdapter

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class MyriadMarket:
    market_id: str
    network_id: int
    token_ids: tuple[str, str]
    token_decimals: int


class MyriadAdapter(VenueAdapter):
    """Record Myriad's anonymous Centrifugo depth and execution feeds."""

    name = "myriad"

    def __init__(
        self,
        *,
        api_url: str = "https://api-v2.myriadprotocol.com",
        websocket_url: str = "wss://ws.myriadprotocol.com/ws",
        refresh_seconds: float = 900,
        rest_requests_per_second: float = 3,
        snapshot_workers: int = 16,
        market_allowlist: Mapping[str, Collection[str]] | None = None,
        max_markets_per_venue: int = 500,
        allow_unbounded_markets: bool = False,
        shard_count: int = 1,
        shard_index: int = 0,
    ) -> None:
        if refresh_seconds <= 0:
            raise ValueError("refresh_seconds must be positive")
        if snapshot_workers <= 0:
            raise ValueError("snapshot_workers must be positive")
        self.api_url = api_url.rstrip("/")
        self.websocket_url = websocket_url
        self.refresh_seconds = refresh_seconds
        self.snapshot_workers = snapshot_workers
        self.market_allowlist = market_allowlist
        self.max_markets_per_venue = max_markets_per_venue
        self.allow_unbounded_markets = allow_unbounded_markets
        self.shard_count = shard_count
        self.shard_index = shard_index
        self.http = RateLimitedHttpClient(requests_per_second=rest_requests_per_second)
        self._session: aiohttp.ClientSession | None = None
        self._snapshot_tasks: set[asyncio.Task[None]] = set()
        self._channel_offsets: dict[str, int] = {}

    async def discover(self) -> list[MyriadMarket]:
        limit = 100
        markets_by_id: dict[str, MyriadMarket] = {}
        duplicate_count = 0
        expected_total = 0
        # Myriad caps pages at 100 and sorts this query by live 24h volume.
        # Rows can move across the page boundary during one scan, producing
        # overlaps and omissions. Union a few bounded sweeps until the API's
        # declared total is covered.
        for sweep in range(3):
            page = 1
            while True:
                payload = await self.http.get_json(
                    f"{self.api_url}/markets",
                    params={
                        "trading_model": "ob",
                        "state": "open",
                        "sort": "volume_24h",
                        "page": page,
                        "limit": limit,
                    },
                )
                if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
                    raise RuntimeError("Myriad market discovery returned an invalid page")
                data = payload["data"]
                for item in data:
                    market = _parse_market(item)
                    if market is not None:
                        if market.market_id in markets_by_id:
                            duplicate_count += 1
                            continue
                        markets_by_id[market.market_id] = market
                pagination = payload.get("pagination")
                if isinstance(pagination, dict):
                    total = pagination.get("total")
                    if _is_int(total) and total > 0:
                        expected_total = max(expected_total, int(total))
                    has_next = pagination.get("hasNext")
                else:
                    has_next = None
                if has_next is False or not data or len(data) < limit:
                    break
                if has_next is not True:
                    total_pages = (
                        pagination.get("totalPages")
                        if isinstance(pagination, dict)
                        else None
                    )
                    if not isinstance(total_pages, int) or page >= total_pages:
                        break
                page += 1

            if expected_total == 0 or len(markets_by_id) >= expected_total:
                break
            logger.info(
                "Myriad discovery sweep %s found %s/%s markets; retrying unstable pagination",
                sweep + 1,
                len(markets_by_id),
                expected_total,
            )

        if duplicate_count:
            logger.info("deduplicated %s repeated Myriad market rows", duplicate_count)
        if expected_total and len(markets_by_id) < expected_total:
            logger.warning(
                "Myriad discovery remained incomplete after retries: %s/%s markets",
                len(markets_by_id),
                expected_total,
            )
        return list(
            select_markets(
                self.name,
                markets_by_id.values(),
                identifier=lambda market: market.market_id,
                allowlist=self.market_allowlist,
                max_markets=self.max_markets_per_venue,
                allow_unbounded=self.allow_unbounded_markets,
                shard_count=self.shard_count,
                shard_index=self.shard_index,
            )
        )

    async def run(self, emit: EventEmitter, stop: asyncio.Event) -> None:
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=None, sock_connect=20, sock_read=None)
        )
        try:
            while not stop.is_set():
                markets = await self.discover()
                if not markets:
                    raise RuntimeError("Myriad discovery returned no open order-book markets")
                try:
                    await asyncio.wait_for(
                        self._connection(markets, emit, stop), timeout=self.refresh_seconds
                    )
                except TimeoutError:
                    logger.info("refreshing Myriad market universe")
        finally:
            for task in self._snapshot_tasks:
                task.cancel()
            if self._snapshot_tasks:
                await asyncio.gather(*self._snapshot_tasks, return_exceptions=True)

    async def _connection(
        self,
        markets: list[MyriadMarket],
        emit: EventEmitter,
        stop: asyncio.Event,
    ) -> None:
        assert self._session is not None
        by_market = {market.market_id: market for market in markets}
        backoff = ExponentialBackoff()
        while not stop.is_set():
            connection_id = uuid.uuid4().hex
            pending: dict[int, str] = {}
            try:
                async with self._session.ws_connect(
                    self.websocket_url,
                    heartbeat=None,
                    receive_timeout=45,
                    max_msg_size=32 * 1024 * 1024,
                ) as ws:
                    await ws.send_json({"connect": {}, "id": 1})
                    connected = False
                    async for message in ws:
                        if message.type == aiohttp.WSMsgType.TEXT:
                            frame = message.data.encode("utf-8")
                        elif message.type == aiohttp.WSMsgType.BINARY:
                            frame = bytes(message.data)
                        elif message.type in {
                            aiohttp.WSMsgType.CLOSE,
                            aiohttp.WSMsgType.CLOSED,
                            aiohttp.WSMsgType.ERROR,
                        }:
                            break
                        else:
                            continue

                        lines = [line for line in frame.split(b"\n") if line]
                        for line_index, line in enumerate(lines):
                            if line == b"{}":
                                await ws.send_str("{}")

                            decoded = _decode_object(line)
                            if not connected and isinstance(decoded, dict) and "connect" in decoded:
                                connected = True
                                commands, pending = _subscription_commands(markets, first_id=2)
                                packed = b"\n".join(orjson.dumps(item) for item in commands)
                                await ws.send_str(packed.decode())
                                self._spawn_snapshot_all(markets, emit, connection_id)
                                backoff.reset()

                            if isinstance(decoded, dict):
                                request_id = decoded.get("id")
                                result = decoded.get("subscribe")
                                if isinstance(request_id, int) and isinstance(result, dict):
                                    channel = pending.pop(request_id, None)
                                    offset = result.get("offset")
                                    if channel is not None and _is_int(offset):
                                        self._channel_offsets[channel] = int(offset)

                            kind, market_id, venue_ts_ns, sequence, channel, data = (
                                _myriad_metadata(decoded)
                            )
                            gap = False
                            if channel is not None and sequence is not None:
                                previous = self._channel_offsets.get(channel)
                                gap = previous is not None and sequence != previous + 1
                                self._channel_offsets[channel] = sequence
                            if gap and market_id is not None and channel.startswith("orderbook:"):
                                market = by_market.get(market_id)
                                if market is not None:
                                    self._spawn_snapshot_market(market, emit, connection_id)

                            metadata: dict[str, Any] = {
                                "source": "websocket",
                                "transport": "centrifugo-json",
                                "frame_line_index": line_index,
                                "frame_line_count": len(lines),
                                "channel": channel,
                                "sequence_available": sequence is not None,
                                "sequence_gap": gap,
                            }
                            market = by_market.get(market_id or "")
                            if market is not None:
                                metadata.update(_market_metadata(market))
                            if data is not None and kind == EventKind.BOOK_DELTA:
                                metadata["full_replacement"] = False

                            await emit(
                                RawMarketEvent(
                                    venue=self.name,
                                    kind=kind,
                                    received_wall_ns=time.time_ns(),
                                    received_mono_ns=time.monotonic_ns(),
                                    connection_id=connection_id,
                                    payload=line,
                                    market_id=market_id,
                                    venue_ts_ns=venue_ts_ns,
                                    sequence=sequence,
                                    metadata=metadata,
                                )
                            )
            except asyncio.CancelledError:
                raise
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                logger.warning("Myriad WebSocket reconnect after %r", exc)
            try:
                await asyncio.wait_for(stop.wait(), timeout=backoff.next_delay())
            except TimeoutError:
                pass

    async def _snapshot(
        self,
        market: MyriadMarket,
        outcome: int,
        emit: EventEmitter,
        connection_id: str,
    ) -> None:
        started_ns = time.time_ns()
        try:
            payload = await self.http.get_json(
                f"{self.api_url}/markets/{market.market_id}/orderbook",
                params={"network_id": market.network_id, "outcome": outcome},
            )
        except Exception as exc:
            logger.warning(
                "Myriad snapshot failed for %s outcome %s: %r",
                market.market_id,
                outcome,
                exc,
            )
            return
        finished_ns = time.time_ns()
        kind = _myriad_snapshot_kind(payload)
        metadata = {
            "source": "rest_snapshot",
            "request_started_ns": started_ns,
            "request_finished_ns": finished_ns,
            "outcome": outcome,
            "full_replacement": kind == EventKind.BOOK_SNAPSHOT,
            "sequence_available": False,
            **_market_metadata(market),
        }
        await emit(
            RawMarketEvent(
                venue=self.name,
                kind=kind,
                received_wall_ns=finished_ns,
                received_mono_ns=time.monotonic_ns(),
                connection_id=connection_id,
                payload=orjson.dumps(payload),
                market_id=market.market_id,
                asset_id=market.token_ids[outcome],
                metadata=metadata,
            )
        )

    async def _snapshot_all(
        self,
        markets: list[MyriadMarket],
        emit: EventEmitter,
        connection_id: str,
    ) -> None:
        queue: asyncio.Queue[tuple[MyriadMarket, int]] = asyncio.Queue()
        for market in markets:
            queue.put_nowait((market, 0))
            queue.put_nowait((market, 1))

        async def worker() -> None:
            while True:
                try:
                    market, outcome = queue.get_nowait()
                except asyncio.QueueEmpty:
                    return
                try:
                    await self._snapshot(market, outcome, emit, connection_id)
                finally:
                    queue.task_done()

        workers = [
            asyncio.create_task(worker())
            for _ in range(min(self.snapshot_workers, queue.qsize()))
        ]
        await asyncio.gather(*workers)

    def _spawn_snapshot_all(
        self,
        markets: list[MyriadMarket],
        emit: EventEmitter,
        connection_id: str,
    ) -> None:
        task = asyncio.create_task(self._snapshot_all(markets, emit, connection_id))
        self._snapshot_tasks.add(task)
        task.add_done_callback(self._snapshot_tasks.discard)

    def _spawn_snapshot_market(
        self,
        market: MyriadMarket,
        emit: EventEmitter,
        connection_id: str,
    ) -> None:
        async def both() -> None:
            await asyncio.gather(
                self._snapshot(market, 0, emit, connection_id),
                self._snapshot(market, 1, emit, connection_id),
            )

        task = asyncio.create_task(both())
        self._snapshot_tasks.add(task)
        task.add_done_callback(self._snapshot_tasks.discard)

    async def close(self) -> None:
        for task in self._snapshot_tasks:
            task.cancel()
        if self._snapshot_tasks:
            await asyncio.gather(*self._snapshot_tasks, return_exceptions=True)
        await self.http.close()
        if self._session is not None:
            with contextlib.suppress(Exception):
                await self._session.close()


def _parse_market(value: Any) -> MyriadMarket | None:
    if not isinstance(value, dict) or value.get("id") is None:
        return None
    network_id = value.get("networkId")
    if not _is_int(network_id):
        return None
    outcomes = value.get("outcomes")
    if not isinstance(outcomes, list):
        return None
    token_ids: dict[int, str] = {}
    for outcome in outcomes:
        if not isinstance(outcome, dict) or not _is_int(outcome.get("id")):
            continue
        outcome_id = int(outcome["id"])
        token_id = outcome.get("tokenId")
        if outcome_id in {0, 1} and token_id is not None:
            token_ids[outcome_id] = str(token_id)
    if set(token_ids) != {0, 1}:
        return None
    token = value.get("token")
    decimals = token.get("decimals") if isinstance(token, dict) else None
    if not _is_int(decimals) or not 0 <= int(decimals) <= 36:
        return None
    return MyriadMarket(
        market_id=str(value["id"]),
        network_id=int(network_id),
        token_ids=(token_ids[0], token_ids[1]),
        token_decimals=int(decimals),
    )


def _subscription_commands(
    markets: list[MyriadMarket], *, first_id: int
) -> tuple[list[dict[str, Any]], dict[int, str]]:
    commands: list[dict[str, Any]] = []
    pending: dict[int, str] = {}
    request_id = first_id
    for namespace in ("orderbook", "trades", "settlements", "prices"):
        for market in markets:
            channel = f"{namespace}:{market.network_id}:{market.market_id}"
            pending[request_id] = channel
            commands.append(
                {
                    "subscribe": {
                        "channel": channel,
                        "positioned": True,
                        "recoverable": True,
                    },
                    "id": request_id,
                }
            )
            request_id += 1
    return commands, pending


def _decode_object(payload: bytes) -> dict[str, Any] | None:
    try:
        decoded = orjson.loads(payload)
    except orjson.JSONDecodeError:
        return None
    return decoded if isinstance(decoded, dict) else None


def _myriad_metadata(
    message: dict[str, Any] | None,
) -> tuple[EventKind, str | None, int | None, int | None, str | None, Any]:
    if not isinstance(message, dict):
        return EventKind.UNKNOWN, None, None, None, None, None
    push = message.get("push")
    if not isinstance(push, dict):
        if not message:
            return EventKind.HEARTBEAT, None, None, None, None, None
        return EventKind.CONTROL, None, None, None, None, None
    channel = push.get("channel")
    publication = push.get("pub")
    if not isinstance(channel, str) or not isinstance(publication, dict):
        return EventKind.CONTROL, None, None, None, None, None
    data = publication.get("data")
    parts = channel.split(":")
    market_id = parts[2] if len(parts) >= 3 and parts[2] != "*" else None
    namespace = parts[0] if parts else ""
    kinds = {
        "orderbook": EventKind.BOOK_DELTA,
        "trades": EventKind.TRADE,
        "settlements": EventKind.TRADE,
        "prices": EventKind.CONTROL,
        "markets": EventKind.MARKET_STATUS,
    }
    venue_ts_ns = None
    if isinstance(data, dict) and _is_int(data.get("ts")):
        venue_ts_ns = int(data["ts"]) * 1_000_000
    offset = publication.get("offset")
    sequence = int(offset) if _is_int(offset) else None
    return kinds.get(namespace, EventKind.UNKNOWN), market_id, venue_ts_ns, sequence, channel, data


def _myriad_snapshot_kind(value: Any) -> EventKind:
    if not isinstance(value, dict):
        return EventKind.UNKNOWN
    if not isinstance(value.get("bids"), list) or not isinstance(value.get("asks"), list):
        return EventKind.UNKNOWN
    return EventKind.BOOK_SNAPSHOT


def _market_metadata(market: MyriadMarket) -> dict[str, Any]:
    return {
        "network_id": market.network_id,
        "outcome_token_ids": list(market.token_ids),
        "price_decimals": 18,
        "amount_decimals": market.token_decimals,
    }


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)
