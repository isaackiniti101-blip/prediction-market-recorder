import time

import pyarrow.parquet as pq
import pytest

from rika_pipeline.compact import _parquet_record, compact_segment
from rika_pipeline.models import EventKind, RawMarketEvent
from rika_pipeline.storage import SegmentWriter


def test_compact_segment_to_parquet(tmp_path) -> None:
    writer = SegmentWriter(tmp_path / "raw", "venue", max_uncompressed_bytes=1)
    segment = writer.append(
        RawMarketEvent(
            venue="venue",
            kind=EventKind.BOOK_SNAPSHOT,
            received_wall_ns=time.time_ns(),
            received_mono_ns=time.monotonic_ns(),
            connection_id="connection",
            payload=b'{"book":true}',
            market_id="market",
        )
    )
    assert segment is not None
    output = compact_segment(segment.path, tmp_path / "parquet")
    table = pq.read_table(output)
    assert table.num_rows == 1
    assert table.column("payload")[0].as_py() == b'{"book":true}'
    assert not list(tmp_path.rglob("*.partial"))


def test_compaction_rejects_invalid_base64() -> None:
    with pytest.raises(ValueError):
        _parquet_record(
            {
                "schema_version": 1,
                "venue": "venue",
                "kind": "book_snapshot",
                "received_wall_ns": 1,
                "received_mono_ns": 2,
                "connection_id": "connection",
                "payload_b64": "not base64!",
            },
            "source.ndjson.zst",
        )


def test_compaction_rejects_nonpositive_batch_size(tmp_path) -> None:
    source = tmp_path / "missing.ndjson.zst"
    with pytest.raises(ValueError, match="batch_size"):
        compact_segment(source, tmp_path / "out", batch_size=0)
