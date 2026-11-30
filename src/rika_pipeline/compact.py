from __future__ import annotations

import argparse
import base64
import contextlib
import os
import pathlib
from collections.abc import Iterable
from typing import Any

import orjson
import pyarrow as pa
import pyarrow.parquet as pq

from .replay import iter_segment


SCHEMA = pa.schema(
    [
        ("schema_version", pa.int16()),
        ("venue", pa.string()),
        ("kind", pa.string()),
        ("market_id", pa.string()),
        ("asset_id", pa.string()),
        ("venue_ts_ns", pa.int64()),
        ("received_wall_ns", pa.int64()),
        ("received_mono_ns", pa.int64()),
        ("sequence", pa.int64()),
        ("connection_id", pa.string()),
        ("payload", pa.binary()),
        ("metadata_json", pa.string()),
        ("source_segment", pa.string()),
    ]
)


def compact_segment(
    source: pathlib.Path,
    destination_root: pathlib.Path,
    *,
    batch_size: int = 100_000,
) -> pathlib.Path:
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    records = iter_segment(source)
    first = next(records, None)
    if first is None:
        raise ValueError(f"empty segment: {source}")
    venue = str(first["venue"])
    relative_parts = source.parts[-5:-1]
    destination = (
        destination_root
        / venue
        / pathlib.Path(*relative_parts)
        / (source.name.removesuffix(".ndjson.zst") + ".parquet")
    )
    destination.parent.mkdir(parents=True, exist_ok=True)
    partial = destination.with_suffix(".parquet.partial")
    writer = pq.ParquetWriter(partial, SCHEMA, compression="zstd", use_dictionary=True)
    try:
        batch: list[dict[str, Any]] = []
        for record in _prepend(first, records):
            batch.append(_parquet_record(record, source.name))
            if len(batch) >= batch_size:
                writer.write_table(pa.Table.from_pylist(batch, schema=SCHEMA))
                batch.clear()
        if batch:
            writer.write_table(pa.Table.from_pylist(batch, schema=SCHEMA))
        writer.close()
    except BaseException:
        with contextlib.suppress(Exception):
            writer.close()
        with contextlib.suppress(FileNotFoundError):
            partial.unlink()
        raise
    with partial.open("r+b") as handle:
        os.fsync(handle.fileno())
    os.replace(partial, destination)
    return destination


def _prepend(first: dict[str, Any], rest: Iterable[dict[str, Any]]) -> Iterable[dict[str, Any]]:
    yield first
    yield from rest


def _parquet_record(record: dict[str, Any], source_segment: str) -> dict[str, Any]:
    return {
        "schema_version": int(record["schema_version"]),
        "venue": str(record["venue"]),
        "kind": str(record["kind"]),
        "market_id": record.get("market_id"),
        "asset_id": record.get("asset_id"),
        "venue_ts_ns": record.get("venue_ts_ns"),
        "received_wall_ns": int(record["received_wall_ns"]),
        "received_mono_ns": int(record["received_mono_ns"]),
        "sequence": record.get("sequence"),
        "connection_id": str(record["connection_id"]),
        "payload": base64.b64decode(record["payload_b64"], validate=True),
        "metadata_json": orjson.dumps(record.get("metadata") or {}).decode("utf-8"),
        "source_segment": source_segment,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Compact raw Rika segments to Parquet")
    parser.add_argument("source", type=pathlib.Path)
    parser.add_argument("destination", type=pathlib.Path)
    args = parser.parse_args()
    sources = [args.source] if args.source.is_file() else sorted(args.source.rglob("*.ndjson.zst"))
    for source in sources:
        print(compact_segment(source, args.destination))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
