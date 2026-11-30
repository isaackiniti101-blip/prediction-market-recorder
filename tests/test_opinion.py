from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import aiohttp
import orjson
import pytest

from rika_pipeline.adapters.opinion import OpinionAdapter, _event_metadata
from rika_pipeline.models import EventKind, MarketSubscription, RawMarketEvent


class FakeHttp:
    def __init__(self, responses: dict[str, Any]) -> None:
        self.responses = responses
        self.calls: list[tuple[str, dict[str, Any] | None]] = []

    async def get_json(
        self,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        attempts: int = 6,
    ) -> Any:
        del attempts
        self.calls.append((url, params))
        if url.endswith("/market"):
            return self.responses["market"]
        if "/market/categorical/" in url:
            return self.responses["categorical"]
        if url.endswith("/token/orderbook"):
            token_id = str((params or {})["token_id"])
            return self.responses[token_id]
        raise AssertionError(f"unexpected URL: {url}")

    async def close(self) -> None:
        return None


async def _collect(target: list[RawMarketEvent], event: RawMarketEvent) -> None:
    target.append(event)


def test_api_key_is_required_and_repr_is_redacted() -> None:
    with pytest.raises(ValueError, match="OPINION_API_KEY"):
        OpinionAdapter("")

    adapter = OpinionAdapter("super-secret")
    assert "super-secret" not in repr(adapter)
    assert "super-secret" not in adapter.websocket_url


@pytest.mark.asyncio
async def test_discovery_expands_embedded_and_fetched_categorical_children() -> None:
    adapter = OpinionAdapter("key")
    adapter.http = FakeHttp(
        {
            "market": {
                "code": 0,
                "result": {
                    "total": 3,
                    "list": [
                        {
                            "marketId": 10,
                            "marketType": 0,
                            "marketTitle": "Binary",
                            "yesTokenId": "yes-10",
                            "noTokenId": "no-10",
                        },
                        {
                            "marketId": 20,
                            "marketType": 1,
                            "marketTitle": "Embedded category",
                            "childMarkets": [
                                {
                                    "marketId": 21,
                                    "marketTitle": "Child",
                                    "yesTokenId": "yes-21",
                                    "noTokenId": "no-21",
                                }
                            ],
                        },
                        {
                            "marketId": 30,
                            "marketType": 1,
                            "marketTitle": "Fetched category",
                            "childMarkets": [],
                        },
                    ],
                },
            },
            "categorical": {
                "code": 0,
                "result": {
                    "data": {
                        "marketId": 30,
                        "childMarkets": [
                            {
                                "marketId": 31,
                                "yesTokenId": "yes-31",
                                "noTokenId": "no-31",
                            }
                        ],
                    }
                },
            },
        }
    )

    discovered = await adapter.discover()

    assert [item.market_id for item in discovered] == ["10", "21", "31"]
    assert discovered[0].asset_ids == ("yes-10", "no-10")
    assert discovered[1].metadata["root_market_id"] == "20"
    assert discovered[2].metadata["root_market_id"] == "30"
    market_call = adapter.http.calls[0]
    assert market_call[1] == {
        "status": "activated",
        "marketType": 2,
        "page": 1,
        "limit": 20,
    }


@pytest.mark.asyncio
async def test_bootstrap_snapshots_both_tokens_and_marks_them_unverified() -> None:
    adapter = OpinionAdapter("key", snapshot_concurrency=2)
    adapter.http = FakeHttp(
        {
            "yes": {
                "code": 0,
                "result": {
                    "tokenId": "yes",
                    "timestamp": 1_700_000_000_123,
                    "bids": [{"price": "0.4", "size": "5"}],
                    "asks": [],
                },
            },
            "no": {
                "code": 0,
                "result": {
                    "tokenId": "no",
                    "timestamp": 1_700_000_000_124,
                    "bids": [],
                    "asks": [{"price": "0.6", "size": "5"}],
                },
            },
        }
    )
    subscription = MarketSubscription(
        venue="opinion",
        market_id="7",
        asset_ids=("yes", "no"),
        metadata={
            "yes_token_id": "yes",
            "no_token_id": "no",
            "root_market_id": None,
        },
    )
    events: list[RawMarketEvent] = []

    await adapter._snapshot_all(
        [subscription], lambda event: _collect(events, event), "connection", 4
    )

    assert {event.asset_id for event in events} == {"yes", "no"}
    assert all(event.kind == EventKind.BOOK_SNAPSHOT for event in events)
    assert all(event.metadata["connection_epoch"] == 4 for event in events)
    assert all(event.metadata["integrity"] == "unverified" for event in events)
    assert all(event.metadata["snapshot_atomic_with_websocket"] is False for event in events)
    assert {event.metadata["outcome"] for event in events} == {"yes", "no"}
    assert sorted(event.venue_ts_ns for event in events if event.venue_ts_ns) == [
        1_700_000_000_123_000_000,
        1_700_000_000_124_000_000,
    ]


class FakeWebSocket:
    def __init__(self, messages: list[Any] | None = None) -> None:
        self.sent: list[dict[str, Any]] = []
        self.messages = messages or []

    async def send_json(self, payload: dict[str, Any]) -> None:
        self.sent.append(payload)

    def __aiter__(self) -> FakeWebSocket:
        self._iterator = iter(self.messages)
        return self

    async def __anext__(self) -> Any:
        try:
            return next(self._iterator)
        except StopIteration as exc:
            raise StopAsyncIteration from exc


class FakeWebSocketContext:
    def __init__(self, websocket: FakeWebSocket) -> None:
        self.websocket = websocket

    async def __aenter__(self) -> FakeWebSocket:
        return self.websocket

    async def __aexit__(self, *args: Any) -> None:
        return None


class FakeSession:
    def __init__(self, websocket: FakeWebSocket) -> None:
        self.websocket = websocket
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.closed = False

    def ws_connect(self, url: str, **kwargs: Any) -> FakeWebSocketContext:
        self.calls.append((url, kwargs))
        return FakeWebSocketContext(self.websocket)

    async def close(self) -> None:
        self.closed = True


@pytest.mark.asyncio
async def test_connection_separates_secret_subscribes_and_labels_epoch() -> None:
    secret = "not-for-logs"
    frame = {
        "marketId": 7,
        "tokenId": "yes",
        "outcomeSide": 1,
        "side": "bids",
        "price": "0.4",
        "size": "5",
        "msgType": "market.depth.diff",
    }
    websocket = FakeWebSocket(
        [SimpleNamespace(type=aiohttp.WSMsgType.TEXT, data=orjson.dumps(frame).decode())]
    )
    session = FakeSession(websocket)
    adapter = OpinionAdapter(secret, subscriptions_per_second=1_000_000)
    adapter._session = session  # type: ignore[assignment]
    adapter.http = FakeHttp(
        {
            "yes": {"code": 0, "result": {"tokenId": "yes", "bids": [], "asks": []}},
            "no": {"code": 0, "result": {"tokenId": "no", "bids": [], "asks": []}},
        }
    )
    subscription = MarketSubscription(
        venue="opinion",
        market_id="7",
        asset_ids=("yes", "no"),
        metadata={"yes_token_id": "yes", "no_token_id": "no"},
    )
    events: list[RawMarketEvent] = []

    await adapter._connection_once(
        [subscription], lambda event: _collect(events, event), asyncio.Event()
    )

    url, kwargs = session.calls[0]
    assert secret not in url
    assert kwargs["params"] == {"apikey": secret}
    assert websocket.sent[0] == {
        "action": "SUBSCRIBE",
        "channel": "market.depth.diff",
        "marketId": 7,
    }
    delta = next(event for event in events if event.kind == EventKind.BOOK_DELTA)
    assert delta.payload == orjson.dumps(frame)
    assert delta.sequence is None
    assert delta.venue_ts_ns is None
    assert delta.metadata["connection_epoch"] == 1
    assert delta.metadata["integrity"] == "unverified"
    controls = [event for event in events if event.kind == EventKind.CONTROL]
    assert [orjson.loads(event.payload)["event"] for event in controls] == [
        "connection_epoch_started",
        "connection_epoch_ended",
    ]


@pytest.mark.asyncio
async def test_application_heartbeat_is_sent() -> None:
    adapter = OpinionAdapter("key", heartbeat_seconds=0.001)
    websocket = FakeWebSocket()
    stop = asyncio.Event()
    task = asyncio.create_task(adapter._heartbeat(websocket, stop))  # type: ignore[arg-type]
    for _ in range(100):
        if websocket.sent:
            break
        await asyncio.sleep(0.001)
    stop.set()
    await task
    assert websocket.sent[0] == {"action": "HEARTBEAT"}


def test_depth_metadata_has_no_invented_remote_time_or_sequence() -> None:
    payload = orjson.dumps(
        {
            "marketId": 9,
            "tokenId": "token",
            "msgType": "market.depth.diff",
            "side": "asks",
            "price": "0.7",
            "size": "0",
        }
    )
    kind, market_id, token_id = _event_metadata(payload)
    assert kind == EventKind.BOOK_DELTA
    assert market_id == "9"
    assert token_id == "token"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "policy, expected",
    [
        ({"max_markets_per_venue": 2}, ["10", "20"]),
        ({"market_allowlist": {"opinion": ("30",)}}, ["30"]),
    ],
)
async def test_discovery_applies_cap_and_allowlist(
    policy: dict[str, Any], expected: list[str]
) -> None:
    adapter = OpinionAdapter("key", **policy)
    adapter.http = FakeHttp(
        {
            "market": {
                "code": 0,
                "result": {
                    "total": 3,
                    "list": [
                        {
                            "marketId": market_id,
                            "marketType": 0,
                            "yesTokenId": f"yes-{market_id}",
                            "noTokenId": f"no-{market_id}",
                        }
                        for market_id in (30, 10, 20)
                    ],
                },
            }
        }
    )

    subscriptions = await adapter.discover()

    assert [subscription.market_id for subscription in subscriptions] == expected
