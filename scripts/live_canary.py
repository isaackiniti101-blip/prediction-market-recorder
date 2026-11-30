"""Read-only end-to-end canary for the public Limitless feed.

This intentionally selects one market, records into a temporary directory,
waits for durable events, closes the pipeline, and replays the resulting
segments. It places no orders and writes nothing to a venue.
"""

from __future__ import annotations

import asyncio
import pathlib
import tempfile
import time

from rika_pipeline.adapters.limitless import LimitlessAdapter
from rika_pipeline.normalizers import normalize_record
from rika_pipeline.replay import iter_segments
from rika_pipeline.storage import Recorder
from rika_pipeline.supervisor import PipelineSupervisor


async def run_canary() -> None:
    with tempfile.TemporaryDirectory(prefix="rika-canary-") as directory:
        root = pathlib.Path(directory)
        recorder = Recorder(root, segment_seconds=2, segment_bytes=1024 * 1024)
        adapter = LimitlessAdapter(max_markets_per_venue=1, discovery_seconds=60)
        supervisor = PipelineSupervisor(recorder, [adapter])
        task = asyncio.create_task(supervisor.run())
        deadline = time.monotonic() + 45
        while recorder.events_written == 0 and time.monotonic() < deadline:
            if task.done():
                await task
            await asyncio.sleep(0.1)
        if recorder.events_written == 0:
            await supervisor.stop()
            await task
            raise RuntimeError("canary received no events within 45 seconds")
        await asyncio.sleep(4)
        await supervisor.stop()
        await task

        records = list(iter_segments(root, "limitless"))
        normalized = [event for record in records for event in normalize_record(record)]
        segments = list(root.rglob("*.ndjson.zst"))
        partials = list(root.rglob("*.partial"))
        if not records or not normalized or partials:
            raise RuntimeError(
                f"invalid canary output records={len(records)} normalized={len(normalized)} "
                f"partials={len(partials)}"
            )
        print(
            {
                "events_written": recorder.events_written,
                "durable_records": len(records),
                "normalized_books": len(normalized),
                "segments": len(segments),
                "partial_files": len(partials),
            }
        )


if __name__ == "__main__":
    asyncio.run(run_canary())
