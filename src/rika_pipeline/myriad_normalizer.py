from __future__ import annotations

import json
from collections import defaultdict
from typing import Any

from .models import EventKind, NormalizedBookEvent, PriceLevel, RawMarketEvent


def normalize_myriad(event: RawMarketEvent) -> list[NormalizedBookEvent]:
    message = _decode_json(event.payload)
    if not isinstance(message, dict):
        return []
    price_decimals = _metadata_scale(event.metadata.get("price_decimals"), default=18)
    amount_decimals = _metadata_scale(event.metadata.get("amount_decimals"), default=18)
    token_ids = event.metadata.get("outcome_token_ids")
    if not isinstance(token_ids, (list, tuple)) or len(token_ids) != 2:
        token_ids = (f"{event.market_id}:0", f"{event.market_id}:1")

    if event.kind == EventKind.BOOK_SNAPSHOT:
        outcome = event.metadata.get("outcome")
        if isinstance(outcome, bool) or not isinstance(outcome, int) or outcome not in {0, 1}:
            return []
        bids = _scaled_array_levels(message.get("bids"), price_decimals, amount_decimals)
        asks = _scaled_array_levels(message.get("asks"), price_decimals, amount_decimals)
        market_id = _optional_string(event.market_id)
        asset_id = _optional_string(event.asset_id or token_ids[outcome])
        if bids is None or asks is None or not market_id or not asset_id:
            return []
        return [
            NormalizedBookEvent(
                venue=event.venue,
                market_id=market_id,
                asset_id=asset_id,
                kind=EventKind.BOOK_SNAPSHOT,
                received_wall_ns=event.received_wall_ns,
                bids=bids,
                asks=asks,
                venue_ts_ns=event.venue_ts_ns,
            )
        ]

    if event.kind != EventKind.BOOK_DELTA:
        return []
    push = message.get("push")
    publication = push.get("pub") if isinstance(push, dict) else None
    data = publication.get("data") if isinstance(publication, dict) else None
    changes = data.get("changes") if isinstance(data, dict) else None
    if not isinstance(changes, list):
        return []
    market_id = _optional_string(
        data.get("marketId") if isinstance(data, dict) else event.market_id
    )
    if not market_id:
        return []
    grouped: dict[int, dict[str, list[PriceLevel]]] = defaultdict(
        lambda: {"bids": [], "asks": []}
    )
    for change in changes:
        if not isinstance(change, dict):
            return []
        outcome = change.get("outcome")
        side = change.get("side")
        if isinstance(outcome, bool) or not isinstance(outcome, int) or outcome not in {0, 1}:
            return []
        if side not in {"bid", "ask"}:
            return []
        price = _scaled_integer_lexeme(change.get("price"), price_decimals)
        amount = _scaled_integer_lexeme(change.get("amount"), amount_decimals)
        if price is None or amount is None:
            return []
        grouped[outcome]["bids" if side == "bid" else "asks"].append(
            PriceLevel(price, amount)
        )
    return [
        NormalizedBookEvent(
            venue=event.venue,
            market_id=market_id,
            asset_id=str(token_ids[outcome]),
            kind=EventKind.BOOK_DELTA,
            received_wall_ns=event.received_wall_ns,
            bids=tuple(sides["bids"]),
            asks=tuple(sides["asks"]),
            sequence=event.sequence,
            venue_ts_ns=event.venue_ts_ns,
        )
        for outcome, sides in sorted(grouped.items())
    ]


def _decode_json(payload: bytes) -> Any | None:
    try:
        return json.loads(payload)
    except (json.JSONDecodeError, UnicodeDecodeError, ValueError):
        return None


def _scaled_array_levels(
    values: Any, price_decimals: int, amount_decimals: int
) -> tuple[PriceLevel, ...] | None:
    if not isinstance(values, list):
        return None
    output: list[PriceLevel] = []
    for item in values:
        if not isinstance(item, list) or len(item) != 2:
            return None
        price = _scaled_integer_lexeme(item[0], price_decimals)
        amount = _scaled_integer_lexeme(item[1], amount_decimals)
        if price is None or amount is None:
            return None
        output.append(PriceLevel(price, amount))
    return tuple(output)


def _scaled_integer_lexeme(value: Any, decimals: int) -> str | None:
    if not isinstance(value, str) or not value or not value.isdigit():
        return None
    integer = int(value)
    if decimals == 0:
        return str(integer)
    digits = str(integer).rjust(decimals + 1, "0")
    whole, fraction = digits[:-decimals], digits[-decimals:]
    fraction = fraction.rstrip("0")
    return whole if not fraction else f"{whole}.{fraction}"


def _metadata_scale(value: Any, *, default: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= 36:
        return default
    return value


def _optional_string(value: Any) -> str | None:
    return None if value is None else str(value)
