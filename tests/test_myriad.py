import orjson
import pytest

from rika_pipeline.adapters.myriad import (
    MyriadAdapter,
    MyriadMarket,
    _myriad_metadata,
    _myriad_snapshot_kind,
    _parse_market,
    _subscription_commands,
)
from rika_pipeline.models import EventKind


def market_payload(market_id: int, token_decimals: int = 18) -> dict:
    return {
        "id": market_id,
        "networkId": 56,
        "token": {"decimals": token_decimals},
        "outcomes": [
            {"id": 0, "tokenId": str(market_id * 2)},
            {"id": 1, "tokenId": str(market_id * 2 + 1)},
        ],
    }


def test_parse_market_requires_both_binary_outcomes() -> None:
    assert _parse_market(market_payload(42)) == MyriadMarket(
        market_id="42",
        network_id=56,
        token_ids=("84", "85"),
        token_decimals=18,
    )
    partial = market_payload(42)
    partial["outcomes"] = partial["outcomes"][:1]
    assert _parse_market(partial) is None


@pytest.mark.asyncio
async def test_discovery_paginates_and_applies_cap() -> None:
    adapter = MyriadAdapter(max_markets_per_venue=2)
    calls = []
    pages = [
        {
            "data": [market_payload(index) for index in range(1, 101)],
            "pagination": {"hasNext": True, "totalPages": 2},
        },
        {
            "data": [market_payload(101)],
            "pagination": {"hasNext": False, "totalPages": 2},
        },
    ]

    async def get_json(url: str, *, params: dict[str, object]) -> object:
        calls.append((url, params))
        return pages[len(calls) - 1]

    adapter.http.get_json = get_json  # type: ignore[method-assign]
    try:
        markets = await adapter.discover()
    finally:
        await adapter.close()

    assert [market.market_id for market in markets] == ["1", "10"]
    assert [params["page"] for _, params in calls] == [1, 2]


@pytest.mark.asyncio
async def test_discovery_deduplicates_pagination_overlap() -> None:
    adapter = MyriadAdapter(max_markets_per_venue=500)
    calls = []
    pages = [
        {
            "data": [market_payload(index) for index in range(1, 101)],
            "pagination": {"hasNext": True, "totalPages": 2},
        },
        {
            "data": [market_payload(100), market_payload(101)],
            "pagination": {"hasNext": False, "totalPages": 2},
        },
    ]

    async def get_json(url: str, *, params: dict[str, object]) -> object:
        calls.append((url, params))
        return pages[len(calls) - 1]

    adapter.http.get_json = get_json  # type: ignore[method-assign]
    try:
        markets = await adapter.discover()
    finally:
        await adapter.close()

    assert len(markets) == 101
    assert len({market.market_id for market in markets}) == 101
    assert [params["page"] for _, params in calls] == [1, 2]


@pytest.mark.asyncio
async def test_discovery_repeats_unstable_pages_until_declared_total_is_covered() -> None:
    adapter = MyriadAdapter(max_markets_per_venue=500)
    calls = []
    pages = [
        {
            "data": [market_payload(index) for index in range(1, 101)],
            "pagination": {"hasNext": True, "total": 135, "totalPages": 2},
        },
        {
            "data": [market_payload(index) for index in range(100, 135)],
            "pagination": {"hasNext": False, "total": 135, "totalPages": 2},
        },
        {
            "data": [market_payload(index) for index in range(1, 101)],
            "pagination": {"hasNext": True, "total": 135, "totalPages": 2},
        },
        {
            "data": [market_payload(index) for index in range(101, 136)],
            "pagination": {"hasNext": False, "total": 135, "totalPages": 2},
        },
    ]

    async def get_json(url: str, *, params: dict[str, object]) -> object:
        calls.append((url, params))
        return pages[len(calls) - 1]

    adapter.http.get_json = get_json  # type: ignore[method-assign]
    try:
        markets = await adapter.discover()
    finally:
        await adapter.close()

    assert len(markets) == 135
    assert len({market.market_id for market in markets}) == 135
    assert [params["page"] for _, params in calls] == [1, 2, 1, 2]


def test_all_market_subscriptions_are_one_batchable_command_set() -> None:
    markets = [
        MyriadMarket("42", 56, ("84", "85"), 18),
        MyriadMarket("43", 56, ("86", "87"), 18),
    ]
    commands, pending = _subscription_commands(markets, first_id=2)

    assert len(commands) == 8
    assert commands[0]["subscribe"]["channel"] == "orderbook:56:42"
    assert commands[1]["subscribe"]["channel"] == "orderbook:56:43"
    assert commands[-1]["subscribe"]["channel"] == "prices:56:43"
    assert pending[2] == "orderbook:56:42"
    assert all(command["subscribe"]["positioned"] for command in commands)


def test_myriad_depth_metadata_preserves_offset_and_server_timestamp() -> None:
    payload = orjson.loads(
        orjson.dumps(
            {
                "push": {
                    "channel": "orderbook:56:42",
                    "pub": {
                        "offset": 17,
                        "data": {
                            "marketId": 42,
                            "networkId": 56,
                            "ts": 1_719_835_200_123,
                            "changes": [],
                        },
                    },
                }
            }
        )
    )

    kind, market_id, venue_ts_ns, sequence, channel, data = _myriad_metadata(payload)

    assert kind == EventKind.BOOK_DELTA
    assert market_id == "42"
    assert venue_ts_ns == 1_719_835_200_123_000_000
    assert sequence == 17
    assert channel == "orderbook:56:42"
    assert data["marketId"] == 42


def test_myriad_snapshot_requires_both_sides() -> None:
    assert _myriad_snapshot_kind({"bids": [], "asks": []}) == EventKind.BOOK_SNAPSHOT
    assert _myriad_snapshot_kind({"bids": []}) == EventKind.UNKNOWN
