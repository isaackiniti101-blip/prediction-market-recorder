from __future__ import annotations

import abc
import asyncio
from collections.abc import Awaitable, Callable

from ..models import RawMarketEvent

EventEmitter = Callable[[RawMarketEvent], Awaitable[None]]


class VenueAdapter(abc.ABC):
    name: str

    @abc.abstractmethod
    async def run(self, emit: EventEmitter, stop: asyncio.Event) -> None:
        """Run until stop is set, reconnecting and resnapshotting as needed."""

    async def close(self) -> None:
        """Release resources held by the adapter."""
