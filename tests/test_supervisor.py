import asyncio
import time

import pytest

from rika_pipeline.adapters.base import EventEmitter, VenueAdapter
from rika_pipeline.models import EventKind, RawMarketEvent
from rika_pipeline.storage import Recorder
from rika_pipeline.supervisor import PipelineSupervisor


class OneEventAdapter(VenueAdapter):
    name = "test"

    def __init__(self) -> None:
        self.started = asyncio.Event()
        self.closed = False

    async def run(self, emit: EventEmitter, stop: asyncio.Event) -> None:
        await emit(
            RawMarketEvent(
                venue="test",
                kind=EventKind.UNKNOWN,
                received_wall_ns=time.time_ns(),
                received_mono_ns=time.monotonic_ns(),
                connection_id="connection",
                payload=b"event",
            )
        )
        self.started.set()
        await stop.wait()

    async def close(self) -> None:
        self.closed = True


@pytest.mark.asyncio
async def test_supervisor_stop_drains_recorder_and_closes_adapter(tmp_path) -> None:
    recorder = Recorder(tmp_path)
    adapter = OneEventAdapter()
    supervisor = PipelineSupervisor(recorder, [adapter])
    task = asyncio.create_task(supervisor.run())
    await adapter.started.wait()

    await supervisor.stop()
    await asyncio.wait_for(task, timeout=5)

    assert adapter.closed
    assert recorder.events_written == 1
    assert len(list(tmp_path.rglob("*.ndjson.zst"))) == 1


class FailingRecorder:
    def __init__(self) -> None:
        self.closed_segments: asyncio.Queue = asyncio.Queue()

    async def run(self) -> None:
        raise OSError("disk failed")

    async def emit(self, event: RawMarketEvent) -> None:
        del event

    async def stop(self) -> None:
        return None


class WaitingAdapter(VenueAdapter):
    name = "waiting"

    def __init__(self) -> None:
        self.cancelled = False
        self.closed = False

    async def run(self, emit: EventEmitter, stop: asyncio.Event) -> None:
        del emit
        try:
            await stop.wait()
        except asyncio.CancelledError:
            self.cancelled = True
            raise

    async def close(self) -> None:
        self.closed = True


@pytest.mark.asyncio
async def test_supervisor_observes_recorder_failure_and_cleans_up() -> None:
    adapter = WaitingAdapter()
    supervisor = PipelineSupervisor(FailingRecorder(), [adapter])  # type: ignore[arg-type]

    with pytest.raises(OSError, match="disk failed"):
        await asyncio.wait_for(supervisor.run(), timeout=5)

    assert adapter.cancelled
    assert adapter.closed
