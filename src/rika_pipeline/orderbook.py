from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal

from .models import EventKind, NormalizedBookEvent


class BookIntegrityError(RuntimeError):
    pass


@dataclass(slots=True)
class OrderBook:
    venue: str
    market_id: str
    asset_id: str
    bids: dict[Decimal, Decimal] = field(default_factory=dict)
    asks: dict[Decimal, Decimal] = field(default_factory=dict)
    sequence: int | None = None
    updated_ns: int | None = None

    def apply(self, event: NormalizedBookEvent) -> None:
        if (event.venue, event.market_id, event.asset_id) != (
            self.venue,
            self.market_id,
            self.asset_id,
        ):
            raise BookIntegrityError("event identity does not match order book")
        if event.sequence is not None and self.sequence is not None:
            expected = self.sequence + 1
            if event.kind == EventKind.BOOK_DELTA and event.sequence != expected:
                raise BookIntegrityError(
                    f"sequence gap for {self.asset_id}: expected {expected}, got {event.sequence}"
                )
        if event.kind == EventKind.BOOK_SNAPSHOT:
            self.bids.clear()
            self.asks.clear()
        elif event.kind != EventKind.BOOK_DELTA:
            return
        self._apply_side(self.bids, event.bids)
        self._apply_side(self.asks, event.asks)
        self.sequence = event.sequence if event.sequence is not None else self.sequence
        self.updated_ns = event.received_wall_ns
        self._validate()

    @staticmethod
    def _apply_side(side: dict[Decimal, Decimal], levels: tuple) -> None:
        for level in levels:
            price = Decimal(level.price)
            size = Decimal(level.size)
            if price < 0 or size < 0:
                raise BookIntegrityError("negative price or size")
            if size == 0:
                side.pop(price, None)
            else:
                side[price] = size

    def _validate(self) -> None:
        if self.bids and self.asks and max(self.bids) > min(self.asks):
            raise BookIntegrityError(
                f"crossed book for {self.venue}/{self.asset_id}: "
                f"{max(self.bids)} > {min(self.asks)}"
            )

    @property
    def best_bid(self) -> tuple[Decimal, Decimal] | None:
        if not self.bids:
            return None
        price = max(self.bids)
        return price, self.bids[price]

    @property
    def best_ask(self) -> tuple[Decimal, Decimal] | None:
        if not self.asks:
            return None
        price = min(self.asks)
        return price, self.asks[price]

    def executable_cost(self, side: str, quantity: Decimal) -> Decimal | None:
        """Return quote cost/proceeds for a marketable quantity, or None if depth is insufficient."""
        if quantity <= 0:
            raise ValueError("quantity must be positive")
        if side == "buy":
            levels = sorted(self.asks.items())
        elif side == "sell":
            levels = sorted(self.bids.items(), reverse=True)
        else:
            raise ValueError("side must be 'buy' or 'sell'")
        remaining = quantity
        total = Decimal(0)
        for price, size in levels:
            take = min(remaining, size)
            total += take * price
            remaining -= take
            if remaining == 0:
                return total
        return None
