import asyncio
import base64
import hashlib
import time

import pytest

from rika_pipeline.models import EventKind, RawMarketEvent
from rika_pipeline.replay import iter_segment
from rika_pipeline.storage import AzureSegmentUploader, ClosedSegment, SegmentWriter


def test_segment_round_trip(tmp_path) -> None:
    now = time.time_ns()
    writer = SegmentWriter(tmp_path, "test", max_uncompressed_bytes=1)
    event = RawMarketEvent(
        venue="test",
        kind=EventKind.BOOK_DELTA,
        received_wall_ns=now,
        received_mono_ns=time.monotonic_ns(),
        connection_id="connection",
        payload=b'{"hello":"world"}',
        market_id="market",
        asset_id="asset",
    )
    segment = writer.append(event)
    assert segment is not None
    assert segment.path.suffix == ".zst"
    records = list(iter_segment(segment.path))
    assert len(records) == 1
    assert base64.b64decode(records[0]["payload_b64"]) == b'{"hello":"world"}'
    assert not list(tmp_path.rglob("*.partial"))


def test_rotations_with_identical_timestamps_never_overwrite(tmp_path) -> None:
    now = time.time_ns()
    writer = SegmentWriter(tmp_path, "test", max_uncompressed_bytes=1)
    segments = []
    for payload in (b"first", b"second"):
        segment = writer.append(
            RawMarketEvent(
                venue="test",
                kind=EventKind.BOOK_DELTA,
                received_wall_ns=now,
                received_mono_ns=1,
                connection_id="connection",
                payload=payload,
            )
        )
        assert segment is not None
        segments.append(segment)

    assert segments[0].path != segments[1].path
    assert all(segment.path.exists() for segment in segments)
    payloads = [
        base64.b64decode(list(iter_segment(segment.path))[0]["payload_b64"]) for segment in segments
    ]
    assert payloads == [b"first", b"second"]


class FakeBlob:
    def __init__(self) -> None:
        self.data: bytes | None = None
        self.metadata: dict[str, str] = {}

    async def upload_blob(self, handle, *, overwrite, metadata, max_concurrency) -> None:
        del overwrite, max_concurrency
        if self.data is not None:
            from azure.core.exceptions import ResourceExistsError

            raise ResourceExistsError("exists")
        self.data = handle.read()
        self.metadata = dict(metadata)

    async def get_blob_properties(self):
        class Properties:
            size = len(self.data or b"")
            metadata = self.metadata

        return Properties()


class FakeContainer:
    def __init__(self) -> None:
        self.name: str | None = None
        self.blob = FakeBlob()

    def get_blob_client(self, name: str) -> FakeBlob:
        self.name = name
        return self.blob


def _uploader(container: FakeContainer, *, delete: bool) -> AzureSegmentUploader:
    uploader = object.__new__(AzureSegmentUploader)
    uploader._container = container
    uploader.delete_after_upload = delete
    uploader.prefix = ""
    return uploader


@pytest.mark.asyncio
async def test_azure_upload_is_idempotent_and_deletes_only_verified_copy(tmp_path) -> None:
    path = tmp_path / "venue" / "2026" / "07" / "20" / "00" / "segment.ndjson.zst"
    path.parent.mkdir(parents=True)
    path.write_bytes(b"compressed-segment")
    segment = ClosedSegment(path, "venue", 1, 2, 3, 4)
    container = FakeContainer()

    await _uploader(container, delete=False).upload(segment)
    assert container.name is not None and not container.name.startswith("/")
    assert container.blob.metadata["sha256"] == hashlib.sha256(path.read_bytes()).hexdigest()

    await _uploader(container, delete=True).upload(segment)
    assert not path.exists()


@pytest.mark.asyncio
async def test_recorder_failure_releases_uploader_without_empty_segment(tmp_path) -> None:
    from rika_pipeline.storage import Recorder

    recorder = Recorder(tmp_path)
    task = asyncio.create_task(recorder.run())
    await recorder.emit(
        RawMarketEvent(
            venue="test",
            kind=EventKind.UNKNOWN,
            received_wall_ns=time.time_ns(),
            received_mono_ns=1,
            connection_id="connection",
            payload=b"payload",
            metadata={"not_json": b"bytes"},
        )
    )

    with pytest.raises(TypeError):
        await task
    assert await recorder.closed_segments.get() is None
    assert not list(tmp_path.rglob("*.ndjson.zst"))


@pytest.mark.asyncio
async def test_azure_existing_mismatch_never_deletes_local_segment(tmp_path) -> None:
    path = tmp_path / "venue" / "2026" / "07" / "20" / "00" / "segment.ndjson.zst"
    path.parent.mkdir(parents=True)
    path.write_bytes(b"local-segment")
    segment = ClosedSegment(path, "venue", 1, 2, 3, 4)
    container = FakeContainer()
    container.blob.data = b"different-data"
    container.blob.metadata = {"sha256": "wrong"}

    with pytest.raises(RuntimeError, match="does not match"):
        await _uploader(container, delete=True).upload(segment)
    assert path.exists()
