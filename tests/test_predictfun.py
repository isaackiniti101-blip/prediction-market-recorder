from types import SimpleNamespace

import aiohttp
import orjson
import pytest

from rika_pipeline.adapters.predictfun import (
    PredictFunAdapter,
    _predict_metadata,
    _subscription_response,
)
from rika_pipeline.models import EventKind


def predict_message(topic: str, data: object) -> bytes:
    return orjson.dumps({"type": "M", "topic": topic, "data": data})


def test_predictfun_full_book_parser() -> None:
    payload = predict_message(
        "predictOrderbook/123",
        {
            "version": 1,
            "marketId": 123,
            "updateTimestampMs": 1_736_696_400_000,
            "orderCount": 2,
            "asks": [[0.62, 1500.0]],
            "bids": [[0.61, 2000.0]],
            "lastOrderSettled": None,
            "settlementsPending": {"asks": [], "bids": []},
        },
    )

    assert _predict_metadata(payload) == (
        EventKind.BOOK_SNAPSHOT,
        "123",
        1_736_696_400_000_000_000,
        None,
    )


def test_predictfun_parser_rejects_partial_or_mismatched_book() -> None:
    partial = predict_message(
        "predictOrderbook/123",
        {"marketId": 123, "updateTimestampMs": 1, "bids": []},
    )
    mismatched = predict_message(
        "predictOrderbook/123",
        {"marketId": 456, "updateTimestampMs": 1, "bids": [], "asks": []},
    )

    assert _predict_metadata(partial)[0] == EventKind.UNKNOWN
    assert _predict_metadata(mismatched)[0] == EventKind.UNKNOWN


def test_predictfun_subscription_response_parser() -> None:
    success = orjson.dumps({"type": "R", "requestId": 7, "success": True})
    error = {"code": "invalid_topic", "message": "unknown topic"}
    failure = orjson.dumps({"type": "R", "requestId": 8, "success": False, "error": error})

    assert _subscription_response(success) == (7, True, None)
    assert _subscription_response(failure) == (8, False, error)
    assert _subscription_response(b'{"type":"R","requestId":true,"success":true}') is None


def test_predictfun_status_timestamp_and_heartbeat_parser() -> None:
    status = predict_message(
        "predictTradingStatus/123",
        {"kind": "tradingStatusUpdate", "tsMs": 1234, "marketId": 123},
    )
    heartbeat = predict_message("heartbeat", 1_736_696_400_000)

    assert _predict_metadata(status) == (
        EventKind.MARKET_STATUS,
        "123",
        1_234_000_000,
        None,
    )
    assert _predict_metadata(heartbeat) == (
        EventKind.HEARTBEAT,
        None,
        None,
        1_736_696_400_000,
    )


class FakeWebSocket:
    def __init__(self, messages: list[SimpleNamespace]) -> None:
        self._messages = iter(messages)
        self.sent: list[dict[str, object]] = []

    def __aiter__(self) -> "FakeWebSocket":
        return self

    async def __anext__(self) -> SimpleNamespace:
        try:
            return next(self._messages)
        except StopIteration as exc:
            raise StopAsyncIteration from exc

    async def send_json(self, value: dict[str, object]) -> None:
        self.sent.append(value)


@pytest.mark.asyncio
async def test_heartbeat_is_echoed_before_archival() -> None:
    heartbeat_value = 1_736_696_400_000
    ws = FakeWebSocket(
        [
            SimpleNamespace(
                type=aiohttp.WSMsgType.TEXT,
                data=predict_message("heartbeat", heartbeat_value).decode(),
            )
        ]
    )
    adapter = PredictFunAdapter("test-key")
    events = []

    async def emit(event: object) -> None:
        assert ws.sent == [{"method": "heartbeat", "data": heartbeat_value}]
        events.append(event)

    await adapter._consume_messages(ws, emit, "connection", set(), {}, set())  # type: ignore[arg-type]

    assert len(events) == 1
    assert events[0].kind == EventKind.HEARTBEAT


def test_predictfun_rejects_nonpositive_subscription_rate() -> None:
    with pytest.raises(ValueError, match="subscriptions_per_second"):
        PredictFunAdapter("test-key", subscriptions_per_second=0)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "policy, expected",
    [
        ({"max_markets_per_venue": 2}, ["market-a", "market-b"]),
        ({"market_allowlist": {"predictfun": ("market-c",)}}, ["market-c"]),
    ],
)
async def test_discovery_applies_cap_and_allowlist(
    policy: dict[str, object], expected: list[str]
) -> None:
    adapter = PredictFunAdapter("key", **policy)  # type: ignore[arg-type]

    async def get_json(url: str, *, params: dict[str, object]) -> object:
        return {
            "data": [
                {"id": "market-c"},
                {"id": "market-a"},
                {"id": "market-b"},
            ],
            "cursor": None,
        }

    adapter.http.get_json = get_json  # type: ignore[method-assign]
    try:
        discovered = await adapter.discover()
    finally:
        await adapter.close()

    assert discovered == expected
