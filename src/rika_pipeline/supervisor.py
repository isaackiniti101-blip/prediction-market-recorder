from __future__ import annotations

import asyncio
import logging

from .adapters.base import VenueAdapter
from .storage import AzureSegmentUploader, Recorder

logger = logging.getLogger(__name__)


class PipelineSupervisor:
    def __init__(
        self,
        recorder: Recorder,
        adapters: list[VenueAdapter],
        uploader: AzureSegmentUploader | None = None,
    ) -> None:
        self.recorder = recorder
        self.adapters = adapters
        self.uploader = uploader
        self.stop_event = asyncio.Event()

    async def run(self) -> None:
        recorder_task = asyncio.create_task(self.recorder.run(), name="segment-recorder")
        uploader_task = (
            asyncio.create_task(
                self.uploader.run(self.recorder.closed_segments), name="azure-uploader"
            )
            if self.uploader
            else None
        )
        adapter_tasks = [
            asyncio.create_task(
                adapter.run(self.recorder.emit, self.stop_event), name=f"adapter-{adapter.name}"
            )
            for adapter in self.adapters
        ]
        stop_waiter = asyncio.create_task(self.stop_event.wait(), name="pipeline-stop")
        monitored = [recorder_task, *adapter_tasks, stop_waiter]
        if uploader_task is not None:
            monitored.append(uploader_task)

        failure: BaseException | None = None
        try:
            done, _ = await asyncio.wait(monitored, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                if task is stop_waiter:
                    continue
                if task.cancelled():
                    failure = RuntimeError(f"{task.get_name()} was unexpectedly cancelled")
                    break
                task_failure = task.exception()
                if task_failure is not None:
                    failure = task_failure
                    break
                if not self.stop_event.is_set():
                    failure = RuntimeError(f"{task.get_name()} exited unexpectedly")
                    break
        except asyncio.CancelledError as exc:
            failure = exc
        finally:
            self.stop_event.set()
            stop_waiter.cancel()
            for task in adapter_tasks:
                task.cancel()
            adapter_results = await asyncio.gather(*adapter_tasks, return_exceptions=True)
            close_results = await asyncio.gather(
                *(adapter.close() for adapter in self.adapters), return_exceptions=True
            )

            if not recorder_task.done():
                try:
                    await self.recorder.stop()
                except BaseException as exc:
                    if failure is None:
                        failure = exc
            recorder_result = (await asyncio.gather(recorder_task, return_exceptions=True))[0]
            if (
                failure is None
                and isinstance(recorder_result, BaseException)
                and not isinstance(recorder_result, asyncio.CancelledError)
            ):
                failure = recorder_result

            if uploader_task is not None:
                uploader_result = (await asyncio.gather(uploader_task, return_exceptions=True))[0]
                if (
                    failure is None
                    and isinstance(uploader_result, BaseException)
                    and not isinstance(uploader_result, asyncio.CancelledError)
                ):
                    failure = uploader_result
            if self.uploader:
                await self.uploader.close()

            for result in [*adapter_results, *close_results]:
                if (
                    failure is None
                    and isinstance(result, BaseException)
                    and not isinstance(result, asyncio.CancelledError)
                ):
                    failure = result

        if failure is not None:
            raise failure

    async def stop(self) -> None:
        self.stop_event.set()
