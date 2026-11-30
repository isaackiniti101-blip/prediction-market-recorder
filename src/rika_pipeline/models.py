from __future__ import annotations

import base64
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Mapping


class EventKind(StrEnum):
    BOOK_SNAPSHOT = "book_snapshot"
    BOOK_DELTA = "book_delta"
    TRADE = "trade"
    MARKET_STATUS = "market_status"
    HEARTBEAT = "heartbeat"
    CONTROL = "control"
    UNKNOWN = "unknown"


@dataclass(frozen=True, slots=True)
class RawMarketEvent:
    """An exact venue message plus local timing and connection provenance."""

    venue: str
    kind: EventKind
    received_wall_ns: int
    received_mono_ns: int
    connection_id: str
    payload: bytes
    market_id: str | None = None
    asset_id: str | None = None
    venue_ts_ns: int | None = None
    sequence: int | None = None
    schema_version: int = 1
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def to_record(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "venue": self.venue,
            "kind": self.kind.value,
            "market_id": self.market_id,
            "asset_id": self.asset_id,
            "venue_ts_ns": self.venue_ts_ns,
            "received_wall_ns": self.received_wall_ns,
            "received_mono_ns": self.received_mono_ns,
            "sequence": self.sequence,
            "connection_id": self.connection_id,
            "payload_b64": base64.b64encode(self.payload).decode("ascii"),
            "metadata": dict(self.metadata),
        }

    @classmethod
    def from_record(cls, record: Mapping[str, Any]) -> RawMarketEvent:
        """Rehydrate a persisted record without losing arbitrary payload bytes."""

        encoded_payload = record["payload_b64"]
        if not isinstance(encoded_payload, (str, bytes)):
            raise TypeError("payload_b64 must be a string or bytes")
        metadata = record.get("metadata") or {}
        if not isinstance(metadata, Mapping):
            raise TypeError("metadata must be a mapping")

        def optional_string(value: Any) -> str | None:
            return None if value is None else str(value)

        def optional_int(value: Any) -> int | None:
            return None if value is None else int(value)

        return cls(
            venue=str(record["venue"]),
            kind=EventKind(str(record["kind"])),
            received_wall_ns=int(record["received_wall_ns"]),
            received_mono_ns=int(record["received_mono_ns"]),
            connection_id=str(record["connection_id"]),
            payload=base64.b64decode(encoded_payload, validate=True),
            market_id=optional_string(record.get("market_id")),
            asset_id=optional_string(record.get("asset_id")),
            venue_ts_ns=optional_int(record.get("venue_ts_ns")),
            sequence=optional_int(record.get("sequence")),
            schema_version=int(record.get("schema_version", 1)),
            metadata=dict(metadata),
        )


@dataclass(frozen=True, slots=True)
class PriceLevel:
    price: str
    size: str


@dataclass(frozen=True, slots=True)
class NormalizedBookEvent:
    venue: str
    market_id: str
    asset_id: str
    kind: EventKind
    received_wall_ns: int
    bids: tuple[PriceLevel, ...] = ()
    asks: tuple[PriceLevel, ...] = ()
    sequence: int | None = None
    venue_ts_ns: int | None = None
    checksum: str | None = None


@dataclass(frozen=True, slots=True)
class MarketSubscription:
    venue: str
    market_id: str
    asset_ids: tuple[str, ...]
    metadata: Mapping[str, Any] = field(default_factory=dict)
