from __future__ import annotations

import io
import pathlib
from collections.abc import Iterator
from typing import Any

import orjson
import zstandard


def iter_segment(path: pathlib.Path) -> Iterator[dict[str, Any]]:
    decompressor = zstandard.ZstdDecompressor()
    with path.open("rb") as raw:
        with decompressor.stream_reader(raw) as reader:
            buffered = io.BufferedReader(reader)
            for line in buffered:
                if line.strip():
                    yield orjson.loads(line)


def iter_segments(root: pathlib.Path, venue: str | None = None) -> Iterator[dict[str, Any]]:
    base = root / venue if venue else root
    for path in sorted(base.rglob("*.ndjson.zst")):
        yield from iter_segment(path)
