from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Collection, Iterable, Mapping
from typing import TypeVar

T = TypeVar("T")


class MarketSelectionError(ValueError):
    """Raised when a market-selection policy is ambiguous or unsafe."""


def parse_market_allowlist_json(value: str | None) -> dict[str, tuple[str, ...]] | None:
    """Parse a venue-to-market-ID mapping without accepting credential-like shapes."""

    if value is None or not value.strip():
        return None
    try:
        decoded = json.loads(value)
    except json.JSONDecodeError as exc:
        raise MarketSelectionError(
            f"RIKA_MARKET_ALLOWLIST_JSON must be valid JSON: {exc.msg}"
        ) from exc
    if not isinstance(decoded, dict):
        raise MarketSelectionError(
            "RIKA_MARKET_ALLOWLIST_JSON must be an object mapping venues to arrays"
        )

    result: dict[str, tuple[str, ...]] = {}
    for raw_venue, raw_market_ids in decoded.items():
        if not isinstance(raw_venue, str) or not raw_venue.strip():
            raise MarketSelectionError("allowlist venue names must be non-empty strings")
        venue = raw_venue.strip().lower()
        if venue in result:
            raise MarketSelectionError(f"allowlist contains duplicate normalized venue {venue!r}")
        if not isinstance(raw_market_ids, list):
            raise MarketSelectionError(
                f"allowlist for venue {venue!r} must be a JSON array of market IDs/slugs"
            )

        market_ids: list[str] = []
        seen: set[str] = set()
        for raw_market_id in raw_market_ids:
            if not isinstance(raw_market_id, str) or not raw_market_id.strip():
                raise MarketSelectionError(
                    f"allowlist for venue {venue!r} contains a non-string or empty market ID"
                )
            market_id = raw_market_id.strip()
            if market_id in seen:
                raise MarketSelectionError(
                    f"allowlist for venue {venue!r} contains duplicate market {market_id!r}"
                )
            seen.add(market_id)
            market_ids.append(market_id)
        result[venue] = tuple(sorted(market_ids))
    return result


def market_shard(market_id: str, shard_count: int) -> int:
    """Return a process-independent shard using a versioned stable digest."""

    if not isinstance(market_id, str) or not market_id:
        raise MarketSelectionError("market_id must be a non-empty string")
    if isinstance(shard_count, bool) or shard_count <= 0:
        raise MarketSelectionError("shard_count must be a positive integer")
    digest = hashlib.blake2b(market_id.encode("utf-8"), digest_size=8, person=b"rika-v1").digest()
    return int.from_bytes(digest, "big") % shard_count


def select_markets(
    venue: str,
    candidates: Iterable[T],
    *,
    identifier: Callable[[T], str],
    allowlist: Mapping[str, Collection[str]] | None = None,
    max_markets: int = 500,
    allow_unbounded: bool = False,
    shard_count: int = 1,
    shard_index: int = 0,
) -> tuple[T, ...]:
    """Select, cap, and deterministically partition a stable market set.

    The global cap is applied before sharding, so N parallel workers partition
    one common selected universe rather than each selecting N times the cap.
    """

    normalized_venue = venue.strip().lower()
    if not normalized_venue:
        raise MarketSelectionError("venue must be a non-empty string")
    if isinstance(max_markets, bool) or max_markets <= 0:
        raise MarketSelectionError("max_markets must be a positive integer")
    if not isinstance(allow_unbounded, bool):
        raise MarketSelectionError("allow_unbounded must be a boolean")
    if isinstance(shard_count, bool) or shard_count <= 0:
        raise MarketSelectionError("shard_count must be a positive integer")
    if isinstance(shard_index, bool) or not 0 <= shard_index < shard_count:
        raise MarketSelectionError("shard_index must be between zero and shard_count - 1")

    by_id: dict[str, T] = {}
    for candidate in candidates:
        market_id = identifier(candidate)
        if not isinstance(market_id, str) or not market_id.strip():
            raise MarketSelectionError(
                f"candidate for venue {normalized_venue!r} has an invalid identifier"
            )
        market_id = market_id.strip()
        if market_id in by_id:
            raise MarketSelectionError(
                f"venue {normalized_venue!r} returned duplicate market {market_id!r}"
            )
        by_id[market_id] = candidate

    selected_ids = set(by_id)
    if allowlist is not None:
        allowed = allowlist.get(normalized_venue)
        if allowed is None:
            return ()
        selected_ids.intersection_update(allowed)

    ordered_ids = sorted(selected_ids)
    if not allow_unbounded:
        ordered_ids = ordered_ids[:max_markets]
    ordered_ids = [
        market_id
        for market_id in ordered_ids
        if market_shard(market_id, shard_count) == shard_index
    ]
    return tuple(by_id[market_id] for market_id in ordered_ids)
