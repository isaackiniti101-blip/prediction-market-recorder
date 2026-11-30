from __future__ import annotations

import asyncio
import logging
from typing import Any

import aiohttp

from .backoff import ExponentialBackoff
from .rate_limit import TokenBucket

logger = logging.getLogger(__name__)


class RateLimitedHttpClient:
    def __init__(
        self,
        *,
        requests_per_second: float,
        timeout_seconds: float = 20.0,
        headers: dict[str, str] | None = None,
        session: aiohttp.ClientSession | None = None,
    ) -> None:
        self.bucket = TokenBucket(requests_per_second)
        self.timeout = aiohttp.ClientTimeout(total=timeout_seconds)
        self.headers = headers or {}
        self._session = session
        self._owns_session = session is None

    async def session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(timeout=self.timeout, headers=self.headers)
        return self._session

    async def get_json(
        self,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        attempts: int = 6,
    ) -> Any:
        backoff = ExponentialBackoff()
        for attempt in range(attempts):
            await self.bucket.acquire()
            session = await self.session()
            try:
                async with session.get(url, params=params) as response:
                    if response.status == 429 or response.status >= 500:
                        if attempt + 1 == attempts:
                            response.raise_for_status()
                        retry_after = response.headers.get("Retry-After")
                        delay = float(retry_after) if retry_after else backoff.next_delay()
                        await asyncio.sleep(delay)
                        continue
                    response.raise_for_status()
                    return await response.json(content_type=None)
            except (aiohttp.ClientError, asyncio.TimeoutError):
                if attempt + 1 == attempts:
                    raise
                await asyncio.sleep(backoff.next_delay())
        raise AssertionError("unreachable")

    async def close(self) -> None:
        if self._owns_session and self._session is not None:
            await self._session.close()
