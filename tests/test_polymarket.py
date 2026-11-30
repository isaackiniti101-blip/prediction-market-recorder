import asyncio
from pathlib import Path
from typing import Any

import orjson
import pytest

from rika_pipeline.adapters.polymarket import (
    PolymarketAdapter,
    _frame_metadata,
    _freshness_metadata,
    _json_list,
    _literal_ping_loop,
    _load_static_manifest,
    _safe_market_shards,
    _safe_shards,
    _timestamp_ns,
)
from rika_pipeline.models import EventKind, MarketSubscription


class StubHttp:
    def __init__(self, pages: list[Any]) -> None:
        self.pages = list(pages)
        self.calls: list[tuple[str, dict[str, Any] | None]] = []

    async def get_json(self, url: str, *, params: dict[str, Any] | None = None) -> Any:
        self.calls.append((url, params))
        return self.pages.pop(0)

    async def close(self) -> None:
        return None


def market(
    market_id: str,
    tokens: str | list[str],
    **overrides: Any,
) -> dict[str, Any]:
    value: dict[str, Any] = {
        "id": market_id,
        "conditionId": f"condition-{market_id}",
        "question": f"Question {market_id}",
        "slug": f"market-{market_id}",
        "active": True,
        "closed": False,
        "enableOrderBook": True,
        "clobTokenIds": tokens,
    }
    value.update(overrides)
    return value


@pytest.mark.asyncio
async def test_discovery_uses_keyset_and_filters_each_nested_market() -> None:
    first_page = {
        "events": [
            {
                "id": "event-1",
                "slug": "event-one",
                "markets": [
                    market("open", '["yes", "no"]', secondsDelay=2),
                    market("closed", '["closed-yes"]', closed=True),
                    market("inactive", '["inactive-yes"]', active=False),
                    market("disabled", '["disabled-yes"]', enableOrderBook=False),
                    market("paused", '["paused-yes"]', acceptingOrders=False),
                    market("invalid-tokens", "not-json"),
                ],
            }
        ],
        "next_cursor": "cursor-1",
    }
    second_page = {
        "events": [
            {
                "id": "event-2",
                "slug": "event-two",
                "markets": [market("second", ["asset-2", "asset-2", "asset-3"])],
            }
        ]
    }
    http = StubHttp([first_page, second_page])
    adapter = PolymarketAdapter(gamma_url="https://gamma.test")
    adapter.http = http  # type: ignore[assignment]

    subscriptions = await adapter.discover()

    assert [subscription.market_id for subscription in subscriptions] == [
        "condition-open",
        "condition-second",
    ]
    assert subscriptions[0].asset_ids == ("yes", "no")
    assert subscriptions[0].metadata["event_id"] == "event-1"
    assert subscriptions[0].metadata["seconds_delay"] == 2
    assert subscriptions[1].asset_ids == ("asset-2", "asset-3")
    assert http.calls == [
        (
            "https://gamma.test/events/keyset",
            {"closed": "false", "limit": 500},
        ),
        (
            "https://gamma.test/events/keyset",
            {"closed": "false", "limit": 500, "after_cursor": "cursor-1"},
        ),
    ]


@pytest.mark.asyncio
async def test_discovery_rejects_repeated_keyset_cursor() -> None:
    page = {"events": [], "next_cursor": "same-cursor"}
    http = StubHttp([page, page])
    adapter = PolymarketAdapter()
    adapter.http = http  # type: ignore[assignment]

    with pytest.raises(RuntimeError, match="repeated a keyset cursor"):
        await adapter.discover()


def test_json_encoded_token_ids_and_safe_sharding() -> None:
    assert _json_list('["1", 2]') == ["1", "2"]
    assert _json_list("invalid") == []
    assert _safe_shards(["c", "a", "b", "a"], 2) == [["a", "b"], ["c"]]
    with pytest.raises(ValueError, match="positive"):
        _safe_shards(["a"], 0)
    with pytest.raises(ValueError, match="assets_per_connection"):
        PolymarketAdapter(assets_per_connection=0)


def test_market_sharding_keeps_outcome_tokens_on_one_connection() -> None:
    subscriptions = [
        MarketSubscription("polymarket", "market-b", ("b-yes", "b-no")),
        MarketSubscription("polymarket", "market-a", ("a-yes", "a-no")),
        MarketSubscription("polymarket", "market-c", ("c-yes", "c-no")),
    ]

    shards = _safe_market_shards(subscriptions, 4)

    assert shards == [
        ["a-no", "a-yes", "b-no", "b-yes"],
        ["c-no", "c-yes"],
    ]
    assert all(len(shard) <= 4 for shard in shards)
    for subscription in subscriptions:
        assert any(set(subscription.asset_ids).issubset(shard) for shard in map(set, shards))


def test_book_frame_is_a_full_replacement_with_exact_millisecond_time() -> None:
    payload = orjson.dumps(
        {
            "event_type": "book",
            "market": "condition",
            "asset_id": "yes",
            "timestamp": "1757908892351",
            "hash": "hash",
            "bids": [{"price": "0.5", "size": "10"}],
            "asks": [],
        }
    )
    frame = _frame_metadata(payload)
    synced: set[str] = set()
    metadata = _freshness_metadata(frame, synced)

    assert frame.kind == EventKind.BOOK_SNAPSHOT
    assert frame.market_id == "condition"
    assert frame.asset_id == "yes"
    assert frame.venue_ts_ns == 1_757_908_892_351_000_000
    assert metadata["full_replacement"] is True
    assert metadata["book_fresh"] is True
    assert synced == {"yes"}


def test_price_change_uses_nested_assets_and_fails_closed_before_snapshot() -> None:
    delta = _frame_metadata(
        orjson.dumps(
            {
                "event_type": "price_change",
                "market": "condition",
                "timestamp": "1757908892352",
                "price_changes": [
                    {
                        "asset_id": "yes",
                        "price": "0.50",
                        "size": "12",
                        "side": "BUY",
                    },
                    {
                        "asset_id": "no",
                        "price": "0.50",
                        "size": "0",
                        "side": "SELL",
                    },
                ],
            }
        )
    )

    assert delta.kind == EventKind.BOOK_DELTA
    assert delta.asset_id is None
    assert delta.asset_ids == ("no", "yes")
    before_snapshot = _freshness_metadata(delta, set())
    assert before_snapshot["absolute_level_sizes"] is True
    assert before_snapshot["book_fresh"] is False
    assert before_snapshot["unsynced_assets"] == ("no", "yes")

    synced = {"no", "yes"}
    after_snapshot = _freshness_metadata(delta, synced)
    assert after_snapshot["book_fresh"] is True
    assert "unsynced_assets" not in after_snapshot

    # A reconnect creates a new empty set, so old connection freshness cannot leak.
    after_reconnect = _freshness_metadata(delta, set())
    assert after_reconnect["book_fresh"] is False


def test_array_of_initial_books_marks_all_assets_synced() -> None:
    frame = _frame_metadata(
        orjson.dumps(
            [
                {
                    "event_type": "book",
                    "market": "condition",
                    "asset_id": "yes",
                    "timestamp": "1757908892351",
                    "bids": [],
                    "asks": [],
                    "hash": "one",
                },
                {
                    "event_type": "book",
                    "market": "condition",
                    "asset_id": "no",
                    "timestamp": "1757908892351",
                    "bids": [],
                    "asks": [],
                    "hash": "two",
                },
            ]
        )
    )
    synced: set[str] = set()
    metadata = _freshness_metadata(frame, synced)

    assert frame.kind == EventKind.BOOK_SNAPSHOT
    assert frame.asset_id is None
    assert frame.snapshot_asset_ids == ("no", "yes")
    assert metadata["full_replacement"] is True
    assert synced == {"no", "yes"}


def test_timestamp_parser_handles_seconds_milliseconds_and_nanoseconds() -> None:
    assert _timestamp_ns("1757908892") == 1_757_908_892_000_000_000
    assert _timestamp_ns("1757908892351") == 1_757_908_892_351_000_000
    assert _timestamp_ns("1757908892351000000") == 1_757_908_892_351_000_000
    assert _timestamp_ns("invalid") is None


class FakeWebSocket:
    def __init__(self) -> None:
        self.messages: list[str] = []

    async def send_str(self, value: str) -> None:
        self.messages.append(value)


@pytest.mark.asyncio
async def test_heartbeat_sends_literal_text_ping() -> None:
    ws = FakeWebSocket()
    stop = asyncio.Event()
    task = asyncio.create_task(  # type: ignore[arg-type]
        _literal_ping_loop(ws, stop, interval_seconds=0.005)
    )
    await asyncio.sleep(0.016)
    stop.set()
    await task

    assert ws.messages
    assert set(ws.messages) == {"PING"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "policy, expected",
    [
        ({"max_markets_per_venue": 2}, ["condition-a", "condition-b"]),
        (
            {"market_allowlist": {"polymarket": ("condition-c",)}},
            ["condition-c"],
        ),
    ],
)
async def test_discovery_applies_cap_and_allowlist(
    policy: dict[str, Any], expected: list[str]
) -> None:
    adapter = PolymarketAdapter(**policy)
    adapter.http = StubHttp(
        [
            {
                "events": [
                    {
                        "id": "event",
                        "markets": [
                            market("c", ["c-yes", "c-no"]),
                            market("a", ["a-yes", "a-no"]),
                            market("b", ["b-yes", "b-no"]),
                        ],
                    }
                ]
            }
        ]
    )  # type: ignore[assignment]

    subscriptions = await adapter.discover()

    assert [subscription.market_id for subscription in subscriptions] == expected


def write_manifest(path: Path, markets: list[dict[str, Any]]) -> Path:
    path.write_bytes(orjson.dumps({"version": 1, "markets": markets}))
    return path


@pytest.mark.asyncio
async def test_static_manifest_bypasses_gamma_and_applies_global_cap(tmp_path: Path) -> None:
    path = write_manifest(
        tmp_path / "markets.json",
        [
            {
                "market_id": "market-c",
                "asset_ids": ["c-yes", "c-no"],
                "metadata": {"slug": "c"},
            },
            {"market_id": "market-a", "asset_ids": ["a-yes", "a-no"]},
            {"market_id": "market-b", "asset_ids": ["b-yes", "b-no"]},
        ],
    )
    adapter = PolymarketAdapter(manifest_path=path, max_markets_per_venue=2)
    gamma_calls = 0

    async def fail_gamma(*args: Any, **kwargs: Any) -> Any:
        nonlocal gamma_calls
        gamma_calls += 1
        raise AssertionError("Gamma must not be called with a static manifest")

    adapter.http.get_json = fail_gamma  # type: ignore[method-assign]

    subscriptions = await adapter.discover()

    assert gamma_calls == 0
    assert [subscription.market_id for subscription in subscriptions] == [
        "market-a",
        "market-b",
    ]
    assert subscriptions[0].asset_ids == ("a-yes", "a-no")
    assert subscriptions[0].metadata == {}


@pytest.mark.parametrize(
    "payload, message",
    [
        ([], "must be a JSON object"),
        ({"version": 2, "markets": []}, "version must be integer 1"),
        ({"version": True, "markets": []}, "version must be integer 1"),
        ({"version": 1, "markets": {}}, "markets must be an array"),
        ({"version": 1, "markets": []}, "must not be empty"),
        ({"version": 1, "markets": ["bad"]}, "market 0 must be an object"),
        (
            {"version": 1, "markets": [{"market_id": "", "asset_ids": ["a"]}]},
            "invalid market_id",
        ),
        (
            {"version": 1, "markets": [{"market_id": "a", "asset_ids": []}]},
            "exactly 2 asset_ids",
        ),
        (
            {"version": 1, "markets": [{"market_id": "a", "asset_ids": ["only"]}]},
            "exactly 2 asset_ids",
        ),
        (
            {
                "version": 1,
                "markets": [{"market_id": "a", "asset_ids": ["one", "two", "three"]}],
            },
            "exactly 2 asset_ids",
        ),
        (
            {
                "version": 1,
                "markets": [
                    {
                        "market_id": "a",
                        "asset_ids": ["yes", "no"],
                        "metadata": [],
                    }
                ],
            },
            "metadata must be an object",
        ),
    ],
)
def test_static_manifest_rejects_malformed_schema(
    tmp_path: Path, payload: Any, message: str
) -> None:
    path = tmp_path / "malformed.json"
    path.write_bytes(orjson.dumps(payload))

    with pytest.raises(ValueError, match=message):
        _load_static_manifest(path)


@pytest.mark.parametrize(
    "markets, message",
    [
        (
            [
                {"market_id": "same", "asset_ids": ["a-yes", "a-no"]},
                {"market_id": "same", "asset_ids": ["b-yes", "b-no"]},
            ],
            "duplicate market_id",
        ),
        (
            [{"market_id": "a", "asset_ids": ["same", "same"]}],
            "duplicate asset_id",
        ),
        (
            [
                {"market_id": "a", "asset_ids": ["shared", "a-no"]},
                {"market_id": "b", "asset_ids": ["shared", "b-no"]},
            ],
            "appears in multiple markets",
        ),
    ],
)
def test_static_manifest_rejects_duplicate_identifiers(
    tmp_path: Path, markets: list[dict[str, Any]], message: str
) -> None:
    path = write_manifest(tmp_path / "duplicates.json", markets)

    with pytest.raises(ValueError, match=message):
        _load_static_manifest(path)


@pytest.mark.asyncio
async def test_static_manifest_cap_precedes_deterministic_process_sharding(
    tmp_path: Path,
) -> None:
    path = write_manifest(
        tmp_path / "shards.json",
        [
            {
                "market_id": f"market-{index:02d}",
                "asset_ids": [f"{index}-yes", f"{index}-no"],
            }
            for index in reversed(range(12))
        ],
    )
    adapters = [
        PolymarketAdapter(
            manifest_path=path,
            max_markets_per_venue=7,
            shard_count=3,
            shard_index=index,
        )
        for index in range(3)
    ]

    first = [await adapter.discover() for adapter in adapters]
    second = [await adapter.discover() for adapter in adapters]
    first_sets = [{market.market_id for market in shard} for shard in first]

    assert first == second
    assert set().union(*first_sets) == {f"market-{index:02d}" for index in range(7)}
    assert sum(len(shard) for shard in first_sets) == 7
    assert all(len(market.asset_ids) == 2 for shard in first for market in shard)
