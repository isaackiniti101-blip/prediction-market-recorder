from __future__ import annotations

import asyncio
import contextlib
import datetime as dt
import hashlib
import os
import pathlib
import sys
import time
import uuid
from dataclasses import dataclass
from typing import BinaryIO

import orjson
import zstandard

from .models import RawMarketEvent


@dataclass(frozen=True, slots=True)
class ClosedSegment:
    path: pathlib.Path
    venue: str
    opened_ns: int
    closed_ns: int
    records: int
    uncompressed_bytes: int


class SegmentWriter:
    """Append-only, compressed raw event segments with atomic close/rename."""

    def __init__(
        self,
        root: pathlib.Path,
        venue: str,
        *,
        max_seconds: float = 60.0,
        max_uncompressed_bytes: int = 256 * 1024 * 1024,
        compression_level: int = 3,
    ) -> None:
        self.root = root
        self.venue = venue
        self.max_seconds = max_seconds
        self.max_uncompressed_bytes = max_uncompressed_bytes
        self.compression_level = compression_level
        self._file: BinaryIO | None = None
        self._stream: BinaryIO | None = None
        self._partial_path: pathlib.Path | None = None
        self._opened_mono = 0.0
        self._opened_ns = 0
        self._records = 0
        self._bytes = 0

    def append(self, event: RawMarketEvent) -> ClosedSegment | None:
        encoded = orjson.dumps(event.to_record(), option=orjson.OPT_APPEND_NEWLINE)
        if self._stream is None:
            self._open(event.received_wall_ns)
        assert self._stream is not None
        self._stream.write(encoded)
        self._records += 1
        self._bytes += len(encoded)
        if self._should_rotate():
            return self.close(event.received_wall_ns)
        return None

    def _open(self, opened_ns: int) -> None:
        opened = dt.datetime.fromtimestamp(opened_ns / 1_000_000_000, tz=dt.UTC)
        directory = self.root / self.venue / opened.strftime("%Y/%m/%d/%H")
        directory.mkdir(parents=True, exist_ok=True)
        timestamp = f"{self.venue}-{opened.strftime('%Y%m%dT%H%M%S')}-{opened_ns}"
        # A received timestamp is not unique. A UUID prevents a later rotation
        # or restarted process from replacing an older immutable segment.
        stem = f"{timestamp}-{uuid.uuid4().hex}"
        self._partial_path = directory / f"{stem}.ndjson.zst.partial"
        self._file = self._partial_path.open("xb", buffering=1024 * 1024)
        compressor = zstandard.ZstdCompressor(level=self.compression_level)
        self._stream = compressor.stream_writer(self._file, closefd=False)
        self._opened_mono = time.monotonic()
        self._opened_ns = opened_ns
        self._records = 0
        self._bytes = 0

    def _should_rotate(self) -> bool:
        return (
            self._bytes >= self.max_uncompressed_bytes
            or time.monotonic() - self._opened_mono >= self.max_seconds
        )

    def close(self, closed_ns: int | None = None) -> ClosedSegment | None:
        if self._stream is None:
            return None
        assert self._file is not None and self._partial_path is not None
        stream = self._stream
        file = self._file
        partial_path = self._partial_path
        final_path = partial_path.with_suffix("")
        try:
            stream.flush(zstandard.FLUSH_FRAME)
            stream.close()
            file.flush()
            os.fsync(file.fileno())
            file.close()
            os.replace(partial_path, final_path)
            _fsync_directory(final_path.parent)
            return ClosedSegment(
                path=final_path,
                venue=self.venue,
                opened_ns=self._opened_ns,
                closed_ns=closed_ns if closed_ns is not None else time.time_ns(),
                records=self._records,
                uncompressed_bytes=self._bytes,
            )
        finally:
            with contextlib.suppress(Exception):
                stream.close()
            with contextlib.suppress(Exception):
                file.close()
            self._file = None
            self._stream = None
            self._partial_path = None


def _fsync_directory(path: pathlib.Path) -> None:
    """Persist a rename where the platform permits directory fsync."""

    try:
        descriptor = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(descriptor)
    except OSError:
        pass
    finally:
        os.close(descriptor)


class Recorder:
    """Single lossless ingress queue feeding independent venue segment writers."""

    def __init__(
        self,
        root: pathlib.Path,
        *,
        queue_size: int = 200_000,
        segment_seconds: float = 60.0,
        segment_bytes: int = 256 * 1024 * 1024,
    ) -> None:
        self.root = root
        self.queue: asyncio.Queue[RawMarketEvent | None] = asyncio.Queue(queue_size)
        self.segment_seconds = segment_seconds
        self.segment_bytes = segment_bytes
        self.closed_segments: asyncio.Queue[ClosedSegment | None] = asyncio.Queue()
        self._writers: dict[str, SegmentWriter] = {}
        self._accepting = True
        self._state_lock = asyncio.Lock()
        self.events_written = 0

    async def emit(self, event: RawMarketEvent) -> None:
        async with self._state_lock:
            if not self._accepting:
                raise RuntimeError("recorder is stopping and no longer accepts events")
            await self.queue.put(event)

    async def run(self) -> None:
        try:
            while True:
                event = await self.queue.get()
                try:
                    if event is None:
                        break
                    writer = self._writers.get(event.venue)
                    if writer is None:
                        writer = SegmentWriter(
                            self.root,
                            event.venue,
                            max_seconds=self.segment_seconds,
                            max_uncompressed_bytes=self.segment_bytes,
                        )
                        self._writers[event.venue] = writer
                    closed = writer.append(event)
                    self.events_written += 1
                    if closed is not None:
                        await self.closed_segments.put(closed)
                finally:
                    self.queue.task_done()
        finally:
            active_error = sys.exc_info()[1]
            close_error: BaseException | None = None
            self._accepting = False
            try:
                for writer in self._writers.values():
                    try:
                        closed = writer.close()
                        if closed is not None:
                            await self.closed_segments.put(closed)
                    except BaseException as exc:
                        if close_error is None:
                            close_error = exc
            finally:
                # Always release the uploader, even after a disk or
                # serialization failure in the recorder.
                await self.closed_segments.put(None)
            if active_error is None and close_error is not None:
                raise close_error

    async def stop(self) -> None:
        async with self._state_lock:
            if not self._accepting:
                return
            self._accepting = False
            await self.queue.put(None)


class AzureSegmentUploader:
    """Uploads immutable closed segments; local deletion is explicitly opt-in."""

    def __init__(
        self,
        connection_string: str,
        container: str,
        *,
        delete_after_upload: bool = False,
        prefix: str = "raw",
    ) -> None:
        from azure.storage.blob.aio import BlobServiceClient

        self._client = BlobServiceClient.from_connection_string(connection_string)
        self._container = self._client.get_container_client(container)
        self.delete_after_upload = delete_after_upload
        self.prefix = prefix.strip("/")

    async def ensure_container(self) -> None:
        try:
            await self._container.create_container()
        except Exception as exc:
            from azure.core.exceptions import ResourceExistsError

            if not isinstance(exc, ResourceExistsError):
                raise

    async def upload(self, segment: ClosedSegment) -> None:
        relative = "/".join(segment.path.parts[-6:])
        blob_name = f"{self.prefix}/{relative}" if self.prefix else relative
        blob = self._container.get_blob_client(blob_name)
        compressed_bytes = segment.path.stat().st_size
        digest = _sha256_file(segment.path)
        metadata = {
            "venue": segment.venue,
            "opened_ns": str(segment.opened_ns),
            "closed_ns": str(segment.closed_ns),
            "records": str(segment.records),
            "uncompressed_bytes": str(segment.uncompressed_bytes),
            "compressed_bytes": str(compressed_bytes),
            "sha256": digest,
        }
        try:
            with segment.path.open("rb") as handle:
                await blob.upload_blob(
                    handle,
                    overwrite=False,
                    metadata=metadata,
                    max_concurrency=2,
                )
        except Exception as exc:
            from azure.core.exceptions import ResourceExistsError

            if not isinstance(exc, ResourceExistsError):
                raise
            properties = await blob.get_blob_properties()
            existing = {
                str(key).lower(): str(value) for key, value in (properties.metadata or {}).items()
            }
            if properties.size != compressed_bytes or any(
                existing.get(key) != value for key, value in metadata.items()
            ):
                raise RuntimeError(
                    f"existing Azure blob does not match immutable segment {segment.path.name}"
                ) from exc
        if self.delete_after_upload:
            segment.path.unlink()

    async def run(self, segments: asyncio.Queue[ClosedSegment | None]) -> None:
        await self.ensure_container()
        while True:
            segment = await segments.get()
            try:
                if segment is None:
                    return
                await self.upload(segment)
            finally:
                segments.task_done()

    async def close(self) -> None:
        with contextlib.suppress(Exception):
            await self._client.close()


def _sha256_file(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()
