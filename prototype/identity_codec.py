"""Reference implementation of Rika V1 semantic identity encoding."""

from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
from struct import pack
from unicodedata import is_normalized


ADAPTER_DOMAIN = b"RIKA_ADAPTER_ID_V1\0"
CONTRACT_VERSION_DOMAIN = b"RIKA_CONTRACT_VERSION_V1\0"
EVENT_NODE_DOMAIN = b"RIKA_EVENT_NODE_V1\0"


class EncodingError(ValueError):
    pass


def _u(value: int, width: int) -> bytes:
    if not isinstance(value, int) or isinstance(value, bool):
        raise EncodingError("integer required")
    try:
        return value.to_bytes(width, "big", signed=False)
    except OverflowError as exc:
        raise EncodingError(f"value does not fit u{width * 8}") from exc


def text(value: str) -> bytes:
    if not isinstance(value, str) or not is_normalized("NFC", value):
        raise EncodingError("text must be an NFC-normalized string")
    return value.encode("utf-8")


def record(fields: list[tuple[int, bytes | None]]) -> bytes:
    if len(fields) > 0xFFFF:
        raise EncodingError("too many fields")
    out = bytearray(pack(">H", len(fields)))
    last_tag = 0
    for tag, value in fields:
        if not 0 < tag <= 0xFFFF or tag <= last_tag:
            raise EncodingError("field tags must be unique and increasing")
        last_tag = tag
        out += pack(">H", tag)
        if value is None:
            out += b"\0"
        else:
            if not isinstance(value, bytes) or len(value) > 0xFFFFFFFF:
                raise EncodingError("field value must be bytes within u32 length")
            out += b"\1" + pack(">I", len(value)) + value
    return bytes(out)


def sequence(values: list[bytes]) -> bytes:
    out = bytearray(pack(">I", len(values)))
    for value in values:
        out += pack(">I", len(value)) + value
    return bytes(out)


@dataclass(frozen=True)
class SourceArtifact:
    artifact_kind: int
    raw_bytes: bytes
    media_type: str
    source_locator: str | None = None
    published_at: int | None = None

    def encode(self) -> bytes:
        if not self.raw_bytes:
            raise EncodingError("source artifact bytes cannot be empty")
        return record([
            (1, _u(self.artifact_kind, 2)),
            (2, self.raw_bytes),
            (3, text(self.media_type)),
            (4, None if self.source_locator is None else text(self.source_locator)),
            (5, None if self.published_at is None else _u(self.published_at, 8)),
        ])

    def sort_key(self) -> tuple[int, int, bytes, bytes]:
        locator = b"" if self.source_locator is None else text(self.source_locator)
        return (self.artifact_kind, self.published_at or 0, sha256(self.raw_bytes).digest(), locator)


@dataclass(frozen=True)
class SourceReference:
    reference_kind: int
    immutable_reference: bytes
    locator: str | None = None

    def encode(self) -> bytes:
        if not self.immutable_reference:
            raise EncodingError("immutable source reference cannot be empty")
        return record([
            (1, _u(self.reference_kind, 2)),
            (2, self.immutable_reference),
            (3, None if self.locator is None else text(self.locator)),
        ])


def adapter_id(platform_namespace: str, chain_namespace: str, adapter_version: int) -> bytes:
    if not platform_namespace or not platform_namespace.isascii() or platform_namespace.lower() != platform_namespace:
        raise EncodingError("platform namespace must be nonempty lowercase ASCII")
    if not chain_namespace or not chain_namespace.isascii() or chain_namespace.lower() != chain_namespace:
        raise EncodingError("chain namespace must be nonempty lowercase ASCII")
    encoded = record([
        (1, text(platform_namespace)),
        (2, text(chain_namespace)),
        (3, _u(adapter_version, 4)),
    ])
    return sha256(ADAPTER_DOMAIN + encoded).digest()


def contract_version_id(
    *,
    adapter: bytes,
    platform_contract_id: bytes,
    source_artifacts: list[SourceArtifact],
    resolution_source: SourceReference,
    observed_at: int,
    platform_market_id: bytes | None = None,
    trading_open_at: int | None = None,
    trading_expires_at: int | None = None,
    supersedes_version_id: bytes | None = None,
) -> bytes:
    if len(adapter) != 32 or not platform_contract_id:
        raise EncodingError("adapter must be bytes32 and contract ID must be nonempty")
    if supersedes_version_id is not None and len(supersedes_version_id) != 32:
        raise EncodingError("superseded version ID must be bytes32")
    ordered = sorted(source_artifacts, key=SourceArtifact.sort_key)
    encoded_artifacts = [item.encode() for item in ordered]
    if not encoded_artifacts or len(set(encoded_artifacts)) != len(encoded_artifacts):
        raise EncodingError("source artifacts must be nonempty and unique")
    encoded = record([
        (1, adapter),
        (2, platform_contract_id),
        (3, platform_market_id),
        (4, sequence(encoded_artifacts)),
        (5, resolution_source.encode()),
        (6, None if trading_open_at is None else _u(trading_open_at, 8)),
        (7, None if trading_expires_at is None else _u(trading_expires_at, 8)),
        (8, _u(observed_at, 8)),
        (9, supersedes_version_id),
    ])
    return sha256(CONTRACT_VERSION_DOMAIN + encoded).digest()


def event_node_id(adapter: bytes, contract_version: bytes, side: str) -> bytes:
    if len(adapter) != 32 or len(contract_version) != 32:
        raise EncodingError("adapter and contract version IDs must be bytes32")
    side_byte = {"YES": b"\0", "NO": b"\1"}.get(side)
    if side_byte is None:
        raise EncodingError("side must be YES or NO")
    encoded = record([(1, adapter), (2, contract_version), (3, side_byte)])
    return sha256(EVENT_NODE_DOMAIN + encoded).digest()
