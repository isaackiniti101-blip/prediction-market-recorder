import json
import time
from decimal import Decimal

import pytest

from rika_pipeline.depth import replay_book
from rika_pipeline.materialize import BookStore
from rika_pipeline.models import EventKind, NormalizedBookEvent, PriceLevel, RawMarketEvent
from rika_pipeline.orderbook import BookIntegrityError
from rika_pipeline.storage import SegmentWriter


def normalized(
    kind: EventKind,
    *,
    bids=(),
    asks=(),
    received_wall_ns: int = 1,
) -> NormalizedBookEvent:
    return NormalizedBookEvent(
        venue="venue",
        market_id="market",
        asset_id="asset",
        kind=kind,
        received_wall_ns=received_wall_ns,
        bids=tuple(PriceLevel(*level) for level in bids),
        asks=tuple(PriceLevel(*level) for level in asks),
    )


def test_store_refuses_delta_before_snapshot() -> None:
    store = BookStore()
    changed = store.apply_normalized(normalized(EventKind.BOOK_DELTA, bids=(("0.4", "2"),)))

    assert changed is None
    assert not store.books


def test_snapshot_replaces_all_old_levels() -> None:
    store = BookStore()
    store.apply_normalized(
        normalized(
            EventKind.BOOK_SNAPSHOT,
            bids=(("0.3", "1"), ("0.4", "2")),
            asks=(("0.6", "3"), ("0.7", "4")),
        )
    )
    book = store.apply_normalized(
        normalized(
            EventKind.BOOK_SNAPSHOT,
            bids=(("0.45", "5"),),
            asks=(("0.55", "6"),),
            received_wall_ns=2,
        )
    )

    assert book is not None
    assert book.bids == {Decimal("0.45"): Decimal("5")}
    assert book.asks == {Decimal("0.55"): Decimal("6")}


def test_invalid_replacement_does_not_corrupt_current_book() -> None:
    store = BookStore()
    original = store.apply_normalized(
        normalized(
            EventKind.BOOK_SNAPSHOT,
            bids=(("0.4", "2"),),
            asks=(("0.6", "3"),),
        )
    )
    assert original is not None

    with pytest.raises(BookIntegrityError, match="crossed book"):
        store.apply_normalized(
            normalized(
                EventKind.BOOK_SNAPSHOT,
                bids=(("0.7", "10"),),
                asks=(("0.6", "10"),),
            )
        )

    assert store.books[("venue", "market", "asset")] is original
    assert original.best_bid == (Decimal("0.4"), Decimal("2"))


def polymarket_raw(kind: EventKind, payload: dict, wall_ns: int) -> RawMarketEvent:
    return RawMarketEvent(
        venue="polymarket",
        kind=kind,
        received_wall_ns=wall_ns,
        received_mono_ns=time.monotonic_ns(),
        connection_id="connection",
        payload=json.dumps(payload).encode(),
        market_id="condition",
    )


def test_replay_skips_pre_snapshot_delta_and_uses_full_replacement(tmp_path) -> None:
    writer = SegmentWriter(tmp_path, "polymarket", max_uncompressed_bytes=1)
    writer.append(
        polymarket_raw(
            EventKind.BOOK_DELTA,
            {
                "event_type": "price_change",
                "market": "condition",
                "price_changes": [
                    {
                        "asset_id": "yes",
                        "side": "BUY",
                        "price": "0.2",
                        "size": "9",
                    }
                ],
            },
            1,
        )
    )
    writer.append(
        polymarket_raw(
            EventKind.BOOK_SNAPSHOT,
            {
                "event_type": "book",
                "market": "condition",
                "asset_id": "yes",
                "bids": [{"price": "0.4", "size": "2"}],
                "asks": [{"price": "0.6", "size": "3"}],
            },
            2,
        )
    )
    writer.append(
        polymarket_raw(
            EventKind.BOOK_SNAPSHOT,
            {
                "event_type": "book",
                "market": "condition",
                "asset_id": "yes",
                "bids": [{"price": "0.45", "size": "4"}],
                "asks": [{"price": "0.55", "size": "5"}],
            },
            3,
        )
    )

    book = replay_book(tmp_path, "polymarket", "condition", "yes")

    assert book is not None
    assert book.bids == {Decimal("0.45"): Decimal("4")}
    assert book.asks == {Decimal("0.55"): Decimal("5")}
