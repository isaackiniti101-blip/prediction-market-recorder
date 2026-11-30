from __future__ import annotations

import argparse
import json
import pathlib
from decimal import Decimal

from .materialize import BookStore
from .normalizers import normalize_record
from .orderbook import OrderBook
from .replay import iter_segments


def replay_book(
    root: pathlib.Path,
    venue: str,
    market_id: str,
    asset_id: str,
    *,
    at_ns: int | None = None,
) -> OrderBook | None:
    store = BookStore()
    key = (venue, market_id, asset_id)
    for record in iter_segments(root, venue):
        received_ns = int(record["received_wall_ns"])
        if at_ns is not None and received_ns > at_ns:
            break
        for event in normalize_record(record):
            if (event.market_id, event.asset_id) != (market_id, asset_id):
                continue
            store.apply_normalized(event)
    return store.books.get(key)


def main() -> int:
    parser = argparse.ArgumentParser(description="Replay one recorded book and inspect depth")
    parser.add_argument("data", type=pathlib.Path)
    parser.add_argument("venue")
    parser.add_argument("market_id")
    parser.add_argument("asset_id")
    parser.add_argument("--at-ns", type=int)
    parser.add_argument("--quantity", type=Decimal, default=Decimal("1"))
    args = parser.parse_args()
    book = replay_book(
        args.data,
        args.venue,
        args.market_id,
        args.asset_id,
        at_ns=args.at_ns,
    )
    if book is None:
        raise SystemExit("no matching book was reconstructed")
    output = {
        "venue": book.venue,
        "market_id": book.market_id,
        "asset_id": book.asset_id,
        "updated_ns": book.updated_ns,
        "best_bid": [str(value) for value in book.best_bid] if book.best_bid else None,
        "best_ask": [str(value) for value in book.best_ask] if book.best_ask else None,
        "buy_cost": _decimal(book.executable_cost("buy", args.quantity)),
        "sell_proceeds": _decimal(book.executable_cost("sell", args.quantity)),
        "quantity": str(args.quantity),
    }
    print(json.dumps(output, indent=2))
    return 0


def _decimal(value: Decimal | None) -> str | None:
    return str(value) if value is not None else None


if __name__ == "__main__":
    raise SystemExit(main())
