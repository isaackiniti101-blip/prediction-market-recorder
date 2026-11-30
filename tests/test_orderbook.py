from decimal import Decimal

import pytest

from rika_pipeline.models import EventKind, NormalizedBookEvent, PriceLevel
from rika_pipeline.orderbook import BookIntegrityError, OrderBook


def event(kind: EventKind, bids=(), asks=(), sequence=None) -> NormalizedBookEvent:
    return NormalizedBookEvent(
        venue="test",
        market_id="market",
        asset_id="yes",
        kind=kind,
        received_wall_ns=1,
        bids=tuple(PriceLevel(*level) for level in bids),
        asks=tuple(PriceLevel(*level) for level in asks),
        sequence=sequence,
    )


def test_snapshot_delta_and_depth_cost() -> None:
    book = OrderBook("test", "market", "yes")
    book.apply(
        event(
            EventKind.BOOK_SNAPSHOT,
            bids=(("0.50", "10"),),
            asks=(("0.55", "4"), ("0.60", "8")),
            sequence=10,
        )
    )
    book.apply(event(EventKind.BOOK_DELTA, bids=(("0.50", "0"), ("0.52", "3")), sequence=11))
    assert book.best_bid == (Decimal("0.52"), Decimal("3"))
    assert book.executable_cost("buy", Decimal("6")) == Decimal("3.40")


def test_sequence_gap_fails_closed() -> None:
    book = OrderBook("test", "market", "yes")
    book.apply(event(EventKind.BOOK_SNAPSHOT, bids=(("0.4", "1"),), sequence=2))
    with pytest.raises(BookIntegrityError, match="sequence gap"):
        book.apply(event(EventKind.BOOK_DELTA, bids=(("0.4", "2"),), sequence=4))


def test_crossed_book_fails_closed() -> None:
    book = OrderBook("test", "market", "yes")
    with pytest.raises(BookIntegrityError, match="crossed book"):
        book.apply(
            event(
                EventKind.BOOK_SNAPSHOT,
                bids=(("0.7", "1"),),
                asks=(("0.6", "1"),),
            )
        )
