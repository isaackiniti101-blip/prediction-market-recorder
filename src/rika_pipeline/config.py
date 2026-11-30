from __future__ import annotations

import os
import pathlib
import socket
from collections.abc import Mapping
from dataclasses import dataclass

from .selection import MarketSelectionError, parse_market_allowlist_json


def _bool(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _strict_bool(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ValueError(f"{name} must be true or false")


def _int(name: str, default: int) -> int:
    value = os.getenv(name)
    return int(value) if value is not None else default


def _positive_int(name: str, default: int) -> int:
    try:
        value = _int(name, default)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive integer") from exc
    if isinstance(value, bool) or value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value


def _optional_path(name: str) -> pathlib.Path | None:
    value = os.getenv(name)
    if value is None or not value.strip():
        return None
    return pathlib.Path(value.strip()).expanduser().resolve()


@dataclass(frozen=True, slots=True)
class Settings:
    data_dir: pathlib.Path
    venues: tuple[str, ...]
    segment_seconds: int
    segment_mib: int
    queue_size: int
    azure_connection_string: str | None
    azure_container: str
    delete_local_after_upload: bool
    opinion_api_key: str | None
    limitless_api_key: str | None
    predictfun_api_key: str | None
    crypto_only: bool
    market_allowlist: Mapping[str, tuple[str, ...]] | None
    max_markets_per_venue: int
    allow_unbounded_markets: bool
    collector_id: str = "local"
    collector_region: str = "local"
    replica_id: str = "primary"
    shard_count: int = 1
    shard_index: int = 0
    polymarket_manifest_path: pathlib.Path | None = None

    @classmethod
    def from_env(cls) -> "Settings":
        venues = tuple(
            part.strip().lower()
            for part in os.getenv("RIKA_VENUES", "polymarket,opinion,limitless,predictfun").split(
                ","
            )
            if part.strip()
        )
        try:
            market_allowlist = parse_market_allowlist_json(os.getenv("RIKA_MARKET_ALLOWLIST_JSON"))
        except MarketSelectionError as exc:
            raise ValueError(str(exc)) from exc
        shard_count = _positive_int("RIKA_SHARD_COUNT", 1)
        shard_index = _int("RIKA_SHARD_INDEX", 0)
        if shard_index < 0 or shard_index >= shard_count:
            raise ValueError("RIKA_SHARD_INDEX must be between zero and RIKA_SHARD_COUNT - 1")
        collector_id = os.getenv("RIKA_COLLECTOR_ID", socket.gethostname()).strip()
        collector_region = os.getenv("RIKA_REGION", os.getenv("AZURE_REGION", "local")).strip()
        replica_id = os.getenv("RIKA_REPLICA_ID", "primary").strip()
        if not collector_id or not collector_region or not replica_id:
            raise ValueError("collector, region, and replica identifiers must be non-empty")
        return cls(
            data_dir=pathlib.Path(os.getenv("RIKA_DATA_DIR", "./data")).resolve(),
            venues=venues,
            segment_seconds=_int("RIKA_SEGMENT_SECONDS", 60),
            segment_mib=_int("RIKA_SEGMENT_MIB", 256),
            queue_size=_int("RIKA_QUEUE_SIZE", 200_000),
            azure_connection_string=os.getenv("AZURE_STORAGE_CONNECTION_STRING"),
            azure_container=os.getenv("RIKA_AZURE_CONTAINER", "market-events"),
            delete_local_after_upload=_bool("RIKA_DELETE_LOCAL_AFTER_UPLOAD", False),
            opinion_api_key=os.getenv("OPINION_API_KEY"),
            limitless_api_key=os.getenv("LIMITLESS_API_KEY"),
            predictfun_api_key=os.getenv("PREDICTFUN_API_KEY"),
            crypto_only=_bool("RIKA_CRYPTO_ONLY", False),
            market_allowlist=market_allowlist,
            max_markets_per_venue=_positive_int("RIKA_MAX_MARKETS_PER_VENUE", 500),
            allow_unbounded_markets=_strict_bool("RIKA_ALLOW_UNBOUNDED_MARKETS", False),
            collector_id=collector_id,
            collector_region=collector_region,
            replica_id=replica_id,
            shard_count=shard_count,
            shard_index=shard_index,
            polymarket_manifest_path=_optional_path("RIKA_POLYMARKET_MANIFEST_PATH"),
        )
