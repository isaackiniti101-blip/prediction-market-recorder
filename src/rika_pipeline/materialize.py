from __future__ import annotations

from collections.abc import Iterable

from .models import EventKind, NormalizedBookEvent, RawMarketEvent
from .normalizers import normalize
from .orderbook import OrderBook


class BookStore:
    """Current verified-or-snapshot-derived books for game and replay consumers."""

    def __init__(self) -> None:
        self.books: dict[tuple[str, str, str], OrderBook] = {}

    def apply_raw(self, event: RawMarketEvent) -> list[OrderBook]:
        changed: list[OrderBook] = []
        for normalized in normalize(event):
            book = self.apply_normalized(normalized)
            if book is not None:
                changed.append(book)
        return changed

    def apply_normalized(self, event: NormalizedBookEvent) -> OrderBook | None:
        """Apply atomically, refusing a delta until a full snapshot exists."""

        key = (event.venue, event.market_id, event.asset_id)
        current = self.books.get(key)
        if current is None and event.kind != EventKind.BOOK_SNAPSHOT:
            return None
        if event.kind == EventKind.BOOK_SNAPSHOT:
            candidate = OrderBook(*key)
        elif current is not None:
            candidate = OrderBook(
                *key,
                bids=dict(current.bids),
                asks=dict(current.asks),
                sequence=current.sequence,
                updated_ns=current.updated_ns,
            )
        else:
            return None
        candidate.apply(event)
        self.books[key] = candidate
        return candidate

    def values(self) -> Iterable[OrderBook]:
        return self.books.values()
