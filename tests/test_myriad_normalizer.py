import json

from rika_pipeline.models import EventKind, RawMarketEvent
from rika_pipeline.normalizers import normalize


def raw(payload: dict, kind: EventKind, **kwargs) -> RawMarketEvent:
    return RawMarketEvent(
        venue="myriad",
        kind=kind,
        received_wall_ns=1,
        received_mono_ns=2,
        connection_id="c",
        payload=json.dumps(payload).encode(),
        market_id="42",
        metadata={
            "price_decimals": 18,
            "amount_decimals": 18,
            "outcome_token_ids": ["84", "85"],
            **kwargs.pop("metadata", {}),
        },
        **kwargs,
    )


def test_myriad_snapshot_scales_prices_and_amounts_exactly() -> None:
    event = raw(
        {
            "bids": [["500000000000000000", "3000000000000000000"]],
            "asks": [["510000000000000000", "2500000000000000000"]],
        },
        EventKind.BOOK_SNAPSHOT,
        asset_id="84",
        metadata={"outcome": 0},
    )

    book = normalize(event)[0]
    assert book.asset_id == "84"
    assert (book.bids[0].price, book.bids[0].size) == ("0.5", "3")
    assert (book.asks[0].price, book.asks[0].size) == ("0.51", "2.5")


def test_myriad_delta_splits_outcomes_and_keeps_zero_deletions() -> None:
    event = raw(
        {
            "push": {
                "channel": "orderbook:56:42",
                "pub": {
                    "offset": 9,
                    "data": {
                        "marketId": 42,
                        "changes": [
                            {
                                "outcome": 0,
                                "side": "bid",
                                "price": "500000000000000000",
                                "amount": "0",
                            },
                            {
                                "outcome": 1,
                                "side": "ask",
                                "price": "510000000000000000",
                                "amount": "2000000000000000000",
                            },
                        ],
                    },
                },
            }
        },
        EventKind.BOOK_DELTA,
        sequence=9,
    )

    books = normalize(event)
    assert [book.asset_id for book in books] == ["84", "85"]
    assert books[0].bids[0].size == "0"
    assert (books[1].asks[0].price, books[1].asks[0].size) == ("0.51", "2")
