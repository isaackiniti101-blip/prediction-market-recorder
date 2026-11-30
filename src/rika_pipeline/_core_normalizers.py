from __future__ import annotations

import json
from collections import defaultdict
from decimal import Decimal, InvalidOperation
from typing import Any

from .models import EventKind, NormalizedBookEvent, PriceLevel, RawMarketEvent


def normalize(event: RawMarketEvent) -> list[NormalizedBookEvent]:
    parsers = {
        "polymarket": _polymarket,
        "limitless": _limitless,
        "predictfun": _predictfun,
        "opinion": _opinion_snapshot,
    }
    parser = parsers.get(event.venue)
    return parser(event) if parser else []


def normalize_record(record: dict[str, Any]) -> list[NormalizedBookEvent]:
    return normalize(RawMarketEvent.from_record(record))


def _polymarket(event: RawMarketEvent) -> list[NormalizedBookEvent]:
    decoded = _decode_json(event.payload)
    if decoded is None:
        return []
    messages = decoded if isinstance(decoded, list) else [decoded]
    output: list[NormalizedBookEvent] = []
    for message in messages:
        if not isinstance(message, dict):
            continue
        event_type = str(message.get("event_type") or "").lower()
        if event_type == "book":
            market_id = _optional_string(message.get("market") or event.market_id)
            asset_id = _optional_string(message.get("asset_id") or event.asset_id)
            bids = _object_levels(message.get("bids"))
            asks = _object_levels(message.get("asks"))
            if market_id and asset_id and bids is not None and asks is not None:
                output.append(
                    NormalizedBookEvent(
                        venue=event.venue,
                        market_id=market_id,
                        asset_id=asset_id,
                        kind=EventKind.BOOK_SNAPSHOT,
                        received_wall_ns=event.received_wall_ns,
                        bids=bids,
                        asks=asks,
                        sequence=event.sequence,
                        venue_ts_ns=event.venue_ts_ns,
                        checksum=_optional_string(message.get("hash")),
                    )
                )
        elif event_type == "price_change":
            changes = message.get("price_changes")
            if not isinstance(changes, list):
                return []

            fresh_assets = _metadata_strings(event.metadata.get("fresh_asset_ids"))
            if event.metadata.get("book_fresh") is False and not fresh_assets:
                continue

            grouped: dict[str, dict[str, list[PriceLevel]]] = defaultdict(
                lambda: {"bids": [], "asks": []}
            )
            for change in changes:
                if not isinstance(change, dict) or change.get("asset_id") is None:
                    return []
                asset_id = str(change["asset_id"])
                if fresh_assets and asset_id not in fresh_assets:
                    continue
                side_value = str(change.get("side") or "").upper()
                if side_value not in {"BUY", "SELL"}:
                    return []
                price = _decimal_lexeme(change.get("price"))
                size = _decimal_lexeme(change.get("size"))
                if price is None or size is None:
                    return []
                side = "bids" if side_value == "BUY" else "asks"
                grouped[asset_id][side].append(PriceLevel(price, size))

            market_id = _optional_string(message.get("market") or event.market_id)
            if market_id:
                for asset_id, sides in grouped.items():
                    output.append(
                        NormalizedBookEvent(
                            venue=event.venue,
                            market_id=market_id,
                            asset_id=asset_id,
                            kind=EventKind.BOOK_DELTA,
                            received_wall_ns=event.received_wall_ns,
                            bids=tuple(sides["bids"]),
                            asks=tuple(sides["asks"]),
                            sequence=event.sequence,
                            venue_ts_ns=event.venue_ts_ns,
                        )
                    )
    return output


def _limitless(event: RawMarketEvent) -> list[NormalizedBookEvent]:
    if event.kind != EventKind.BOOK_SNAPSHOT:
        return []
    message = _decode_json(event.payload)
    if not isinstance(message, dict):
        return []
    nested_book = message.get("orderbook")
    book = nested_book if isinstance(nested_book, dict) else message
    if "bids" not in book or "asks" not in book:
        return []
    bids = _object_levels(book.get("bids"))
    asks = _object_levels(book.get("asks"))
    if bids is None or asks is None:
        return []
    market_id = _optional_string(message.get("marketSlug") or event.market_id)
    if not market_id:
        return []
    return [
        NormalizedBookEvent(
            venue=event.venue,
            market_id=market_id,
            asset_id=f"{market_id}:yes",
            kind=EventKind.BOOK_SNAPSHOT,
            received_wall_ns=event.received_wall_ns,
            bids=bids,
            asks=asks,
            sequence=event.sequence,
            venue_ts_ns=event.venue_ts_ns,
        )
    ]


def _predictfun(event: RawMarketEvent) -> list[NormalizedBookEvent]:
    if event.kind != EventKind.BOOK_SNAPSHOT:
        return []
    message = _decode_json(event.payload)
    if not isinstance(message, dict):
        return []
    if message.get("type") == "M" and not str(message.get("topic") or "").startswith(
        "predictOrderbook/"
    ):
        return []
    data = message.get("data")
    if not isinstance(data, dict) or "asks" not in data or "bids" not in data:
        return []
    market_id = _optional_string(
        data.get("marketId") if data.get("marketId") is not None else event.market_id
    )
    if not market_id:
        return []
    if event.market_id is not None and market_id != str(event.market_id):
        return []
    bids = _array_levels(data.get("bids"))
    asks = _array_levels(data.get("asks"))
    if bids is None or asks is None:
        return []
    return [
        NormalizedBookEvent(
            venue=event.venue,
            market_id=market_id,
            asset_id=f"{market_id}:yes",
            kind=EventKind.BOOK_SNAPSHOT,
            received_wall_ns=event.received_wall_ns,
            bids=bids,
            asks=asks,
            sequence=event.sequence,
            venue_ts_ns=event.venue_ts_ns,
        )
    ]


def _opinion_snapshot(event: RawMarketEvent) -> list[NormalizedBookEvent]:
    if (
        event.kind != EventKind.BOOK_SNAPSHOT
        or event.metadata.get("source") != "rest_snapshot"
        or event.metadata.get("full_replacement") is not True
    ):
        # Opinion's documented diff has no sequence/checksum and does not define
        # whether size is absolute or incremental, nor how deletion is encoded.
        return []
    message = _decode_json(event.payload)
    result = message.get("result", message) if isinstance(message, dict) else None
    if not isinstance(result, dict) or "bids" not in result or "asks" not in result:
        return []
    market_id = _optional_string(event.market_id or result.get("market"))
    result_asset = _optional_string(result.get("tokenId"))
    asset_id = _optional_string(event.asset_id or result_asset)
    if not market_id or not asset_id:
        return []
    if event.asset_id is not None and result_asset is not None and asset_id != result_asset:
        return []
    bids = _object_levels(result.get("bids"))
    asks = _object_levels(result.get("asks"))
    if bids is None or asks is None:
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
            sequence=event.sequence,
            venue_ts_ns=event.venue_ts_ns,
        )
    ]


def _decode_json(payload: bytes) -> Any | None:
    try:
        return json.loads(
            payload,
            parse_float=str,
            parse_int=str,
            parse_constant=_reject_json_constant,
        )
    except (json.JSONDecodeError, UnicodeDecodeError, ValueError):
        return None


def _reject_json_constant(value: str) -> None:
    raise ValueError(f"non-finite JSON number: {value}")


def _object_levels(values: Any) -> tuple[PriceLevel, ...] | None:
    if not isinstance(values, list):
        return None
    output: list[PriceLevel] = []
    for item in values:
        if not isinstance(item, dict) or "price" not in item or "size" not in item:
            return None
        price = _decimal_lexeme(item["price"])
        size = _decimal_lexeme(item["size"])
        if price is None or size is None:
            return None
        output.append(PriceLevel(price, size))
    return tuple(output)


def _array_levels(values: Any) -> tuple[PriceLevel, ...] | None:
    if not isinstance(values, list):
        return None
    output: list[PriceLevel] = []
    for item in values:
        if not isinstance(item, list) or len(item) != 2:
            return None
        price = _decimal_lexeme(item[0])
        size = _decimal_lexeme(item[1])
        if price is None or size is None:
            return None
        output.append(PriceLevel(price, size))
    return tuple(output)


def _decimal_lexeme(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    try:
        decimal = Decimal(value)
    except InvalidOperation:
        return None
    return value if decimal.is_finite() else None


def _metadata_strings(value: Any) -> set[str]:
    if not isinstance(value, (list, tuple, set, frozenset)):
        return set()
    return {str(item) for item in value}


def _optional_string(value: Any) -> str | None:
    return None if value is None else str(value)
