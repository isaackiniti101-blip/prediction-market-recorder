import pytest

from rika_pipeline.adapters.limitless import (
    LimitlessAdapter,
    _flatten_active_clob_slugs,
    _flatten_slugs,
    _limitless_metadata,
)
from rika_pipeline.models import EventKind


def test_flatten_slugs_keeps_leaf_clob_markets_only() -> None:
    payload = [
        {
            "slug": "group-parent",
            "markets": [
                {"slug": "child-one"},
                {"slug": "child-two", "tradeType": "clob"},
            ],
        },
        {"slug": "empty-group", "markets": []},
        {"slug": "standalone"},
        {"slug": "amm-market", "tradeType": "amm"},
    ]

    assert _flatten_slugs(payload) == {"child-one", "child-two", "standalone"}


def test_flatten_active_clob_slugs_requires_explicit_clob_type() -> None:
    payload = [
        {"slug": "clob-one", "tradeType": "clob"},
        {"slug": "amm-one", "tradeType": "amm"},
        {"slug": "untyped"},
        {
            "slug": "group",
            "markets": [
                {"slug": "nested-clob", "tradeType": "clob"},
                {"slug": "nested-amm", "tradeType": "amm"},
            ],
        },
    ]

    assert _flatten_active_clob_slugs(payload) == {"clob-one", "nested-clob"}


@pytest.mark.asyncio
async def test_discovery_paginates_active_markets_and_filters_amms() -> None:
    adapter = LimitlessAdapter()
    calls = []
    pages = [
        {
            "data": [{"slug": f"clob-{index}", "tradeType": "clob"} for index in range(24)]
            + [{"slug": "amm", "tradeType": "amm"}],
            "totalMarketsCount": 26,
        },
        {
            "data": [{"slug": "last-clob", "tradeType": "clob"}],
            "totalMarketsCount": 26,
        },
    ]

    async def get_json(url: str, *, params: dict[str, int]) -> object:
        calls.append((url, params))
        return pages[len(calls) - 1]

    adapter.http.get_json = get_json  # type: ignore[method-assign]
    try:
        discovered = await adapter.discover()
    finally:
        await adapter.close()

    assert len(discovered) == 25
    assert "amm" not in discovered
    assert "last-clob" in discovered
    assert [params["page"] for _, params in calls] == [1, 2]


@pytest.mark.asyncio
async def test_connect_can_force_subscription_before_global_connected_flag() -> None:
    adapter = LimitlessAdapter()
    adapter._slugs = {"market-b", "market-a"}
    emitted = []

    async def emit(event: str, data: object, *, namespace: str) -> None:
        emitted.append((event, data, namespace))

    adapter.sio.emit = emit  # type: ignore[method-assign]
    try:
        assert not adapter.sio.connected
        await adapter._replace_subscription(force=True)
    finally:
        await adapter.close()

    assert emitted == [
        (
            "subscribe_market_prices",
            {"marketSlugs": ["market-a", "market-b"]},
            "/markets",
        )
    ]


def test_limitless_full_book_parser() -> None:
    kind, market_id, venue_ts_ns = _limitless_metadata(
        {
            "marketSlug": "btc-100k-weekly",
            "orderbook": {
                "bids": [{"price": 0.53, "size": 100}],
                "asks": [{"price": 0.55, "size": 80}],
            },
            "timestamp": "2024-01-01T00:00:00.000Z",
        }
    )

    assert kind == EventKind.BOOK_SNAPSHOT
    assert market_id == "btc-100k-weekly"
    assert venue_ts_ns == 1_704_067_200_000_000_000


def test_limitless_parser_rejects_partial_book_shape() -> None:
    kind, market_id, venue_ts_ns = _limitless_metadata(
        {
            "marketSlug": "btc-100k-weekly",
            "orderbook": {"bids": []},
            "timestamp": "2024-01-01T00:00:00.000Z",
        }
    )

    assert kind == EventKind.UNKNOWN
    assert market_id == "btc-100k-weekly"
    assert venue_ts_ns is None


def test_limitless_invalid_timestamp_does_not_invalidate_full_book() -> None:
    kind, market_id, venue_ts_ns = _limitless_metadata(
        {
            "marketSlug": "market",
            "orderbook": {"bids": [], "asks": []},
            "timestamp": "not-a-timestamp",
        }
    )

    assert kind == EventKind.BOOK_SNAPSHOT
    assert market_id == "market"
    assert venue_ts_ns is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "policy, expected",
    [
        ({"max_markets_per_venue": 2}, {"market-a", "market-b"}),
        ({"market_allowlist": {"limitless": ("market-c",)}}, {"market-c"}),
    ],
)
async def test_discovery_applies_cap_and_allowlist(
    policy: dict[str, object], expected: set[str]
) -> None:
    adapter = LimitlessAdapter(**policy)  # type: ignore[arg-type]

    async def get_json(url: str, *, params: dict[str, int]) -> object:
        return {
            "data": [
                {"slug": "market-c", "tradeType": "clob"},
                {"slug": "market-a", "tradeType": "clob"},
                {"slug": "market-b", "tradeType": "clob"},
            ],
            "totalMarketsCount": 3,
        }

    adapter.http.get_json = get_json  # type: ignore[method-assign]
    try:
        discovered = await adapter.discover()
    finally:
        await adapter.close()

    assert discovered == expected
