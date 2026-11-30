import json

import pytest

from rika_pipeline.models import EventKind, RawMarketEvent
from rika_pipeline.normalizers import normalize, normalize_record


def raw(venue: str, payload: dict, kind=EventKind.BOOK_SNAPSHOT, **kwargs) -> RawMarketEvent:
    return RawMarketEvent(
        venue=venue,
        kind=kind,
        received_wall_ns=1,
        received_mono_ns=2,
        connection_id="c",
        payload=json.dumps(payload).encode(),
        **kwargs,
    )


def raw_bytes(venue: str, payload: bytes, kind=EventKind.BOOK_SNAPSHOT, **kwargs) -> RawMarketEvent:
    return RawMarketEvent(
        venue=venue,
        kind=kind,
        received_wall_ns=1,
        received_mono_ns=2,
        connection_id="c",
        payload=payload,
        **kwargs,
    )


def test_polymarket_snapshot_and_absolute_delta() -> None:
    snapshot = raw(
        "polymarket",
        {
            "event_type": "book",
            "market": "condition",
            "asset_id": "yes",
            "bids": [{"price": "0.4", "size": "10"}],
            "asks": [{"price": "0.6", "size": "9"}],
        },
    )
    parsed = normalize(snapshot)
    assert parsed[0].asset_id == "yes"
    assert parsed[0].bids[0].size == "10"

    delta = raw(
        "polymarket",
        {
            "event_type": "price_change",
            "market": "condition",
            "price_changes": [{"asset_id": "yes", "side": "BUY", "price": "0.4", "size": "0"}],
        },
        kind=EventKind.BOOK_DELTA,
    )
    assert normalize(delta)[0].bids[0].size == "0"


def test_limitless_full_book() -> None:
    parsed = normalize(
        raw(
            "limitless",
            {
                "marketSlug": "slug",
                "orderbook": {
                    "bids": [{"price": 0.4, "size": 3}],
                    "asks": [{"price": 0.5, "size": 4}],
                },
            },
        )
    )
    assert parsed[0].asset_id == "slug:yes"
    assert parsed[0].asks[0].price == "0.5"


def test_numeric_decimal_lexemes_are_preserved_exactly() -> None:
    limitless = normalize(
        raw_bytes(
            "limitless",
            b'{"marketSlug":"slug","orderbook":{"bids":[{"price":0.4000,"size":3.000}],"asks":[{"price":5e-1,"size":4}]}}',
        )
    )[0]
    predict = normalize(
        raw_bytes(
            "predictfun",
            b'{"type":"M","topic":"predictOrderbook/12","data":{"marketId":12,"bids":[[0.4000,3.000]],"asks":[[5e-1,4]]}}',
            market_id="12",
        )
    )[0]

    assert (limitless.bids[0].price, limitless.bids[0].size) == ("0.4000", "3.000")
    assert limitless.asks[0].price == "5e-1"
    assert (predict.bids[0].price, predict.bids[0].size) == ("0.4000", "3.000")
    assert predict.asks[0].price == "5e-1"


def test_limitless_rest_snapshot_is_a_full_replacement() -> None:
    parsed = normalize(
        raw_bytes(
            "limitless",
            b'{"tokenId":"yes-token","bids":[{"price":0.25,"size":10000000}],"asks":[{"price":0.36,"size":10000000}]}',
            market_id="slug",
            metadata={"source": "rest_snapshot", "full_replacement": True},
        )
    )

    assert parsed[0].kind == EventKind.BOOK_SNAPSHOT
    assert parsed[0].asset_id == "slug:yes"
    assert parsed[0].bids[0].size == "10000000"


def test_full_book_with_malformed_level_is_rejected_whole() -> None:
    event = raw(
        "limitless",
        {
            "marketSlug": "slug",
            "orderbook": {
                "bids": [{"price": "0.4"}],
                "asks": [{"price": "0.5", "size": "4"}],
            },
        },
    )
    assert normalize(event) == []


def test_predictfun_full_book() -> None:
    parsed = normalize(
        raw(
            "predictfun",
            {
                "type": "M",
                "topic": "predictOrderbook/12",
                "data": {"marketId": 12, "bids": [[0.4, 3]], "asks": [[0.5, 4]]},
            },
        )
    )
    assert parsed[0].market_id == "12"


def test_opinion_diff_is_not_materialized_without_confirmed_semantics() -> None:
    diff = raw(
        "opinion",
        {
            "msgType": "market.depth.diff",
            "marketId": 1,
            "tokenId": "yes",
            "side": "bids",
            "price": "0.2",
            "size": "50",
        },
        kind=EventKind.BOOK_DELTA,
    )
    assert normalize(diff) == []

    spoofed_rest_diff = raw(
        "opinion",
        {"result": {"tokenId": "yes", "bids": [], "asks": []}},
        kind=EventKind.BOOK_DELTA,
        market_id="1",
        asset_id="yes",
        metadata={"source": "rest_snapshot", "full_replacement": True},
    )
    assert normalize(spoofed_rest_diff) == []


def test_opinion_snapshot_keeps_pipeline_market_identity() -> None:
    snapshot = raw(
        "opinion",
        {
            "result": {
                "market": "condition-id",
                "tokenId": "yes",
                "bids": [{"price": "0.2", "size": "5"}],
                "asks": [],
            }
        },
        market_id="numeric-market-id",
        asset_id="yes",
        metadata={
            "source": "rest_snapshot",
            "full_replacement": True,
            "integrity": "unverified",
        },
    )
    parsed = normalize(snapshot)
    assert parsed[0].market_id == "numeric-market-id"


def test_polymarket_unsynced_or_ambiguous_delta_fails_closed() -> None:
    unsynced = raw(
        "polymarket",
        {
            "event_type": "price_change",
            "market": "condition",
            "price_changes": [{"asset_id": "yes", "side": "BUY", "price": "0.4", "size": "2"}],
        },
        kind=EventKind.BOOK_DELTA,
        metadata={"book_fresh": False, "unsynced_assets": ("yes",)},
    )
    ambiguous = raw(
        "polymarket",
        {
            "event_type": "price_change",
            "market": "condition",
            "price_changes": [
                {
                    "asset_id": "yes",
                    "side": "UNKNOWN",
                    "price": "0.4",
                    "size": "2",
                }
            ],
        },
        kind=EventKind.BOOK_DELTA,
    )

    assert normalize(unsynced) == []
    assert normalize(ambiguous) == []


def test_normalize_record_strictly_decodes_payload() -> None:
    record = raw(
        "polymarket",
        {"event_type": "book", "market": "m", "asset_id": "a"},
    ).to_record()
    record["payload_b64"] = "invalid!"
    with pytest.raises(ValueError):
        normalize_record(record)
