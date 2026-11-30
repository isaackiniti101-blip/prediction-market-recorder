"""Stable work-item sharding (aligned with pipeline market_shard idea)."""

from __future__ import annotations

import hashlib


PERSON = b"pc-collect-v1"  # blake2 person max 16 bytes


def item_shard(item_id: str, shard_count: int) -> int:
    if not isinstance(item_id, str) or not item_id.strip():
        raise ValueError("item_id must be a non-empty string")
    if isinstance(shard_count, bool) or shard_count <= 0:
        raise ValueError("shard_count must be a positive integer")
    digest = hashlib.blake2b(
        item_id.strip().encode("utf-8"), digest_size=8, person=PERSON
    ).digest()
    return int.from_bytes(digest, "big") % shard_count


def belongs_to_shard(item_id: str, *, shard_index: int, shard_count: int) -> bool:
    if isinstance(shard_index, bool) or not 0 <= shard_index < shard_count:
        raise ValueError("shard_index must be in [0, shard_count)")
    return item_shard(item_id, shard_count) == shard_index
