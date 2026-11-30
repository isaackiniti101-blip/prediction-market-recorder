from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from decimal import Decimal, InvalidOperation
from typing import Any

from ..http import RateLimitedHttpClient
from .db import WalletDatabase

DATA_API = "https://data-api.polymarket.com"


class PolymarketWalletEnricher:
    def __init__(
        self,
        *,
        value_requests_per_second: float = 80.0,
        position_requests_per_second: float = 12.0,
        concurrency: int = 40,
    ) -> None:
        self.value_client = RateLimitedHttpClient(
            requests_per_second=value_requests_per_second,
            timeout_seconds=30,
        )
        self.position_client = RateLimitedHttpClient(
            requests_per_second=position_requests_per_second,
            timeout_seconds=45,
        )
        self.concurrency = concurrency

    async def close(self) -> None:
        await self.value_client.close()
        await self.position_client.close()

    async def screen_values(
        self,
        database: WalletDatabase,
        addresses: Sequence[str],
        *,
        commit_batch: int = 250,
    ) -> tuple[int, int]:
        successes = 0
        failures = 0
        semaphore = asyncio.Semaphore(self.concurrency)

        async def fetch(address: str) -> tuple[str, str | None, str | None]:
            async with semaphore:
                try:
                    payload = await self.value_client.get_json(
                        f"{DATA_API}/value", params={"user": address}
                    )
                    return address, parse_total_value(payload), None
                except Exception as exc:
                    error = f"{type(exc).__name__}: {exc}"[:1000]
                    return address, None, error

        for start in range(0, len(addresses), commit_batch):
            batch = addresses[start : start + commit_batch]
            results = await asyncio.gather(*(fetch(address) for address in batch))
            for address, value, error in results:
                if error is None:
                    database.save_screening(address, value=value, status="ok")
                    successes += 1
                else:
                    database.save_screening(
                        address, value=None, status="error", error=error
                    )
                    failures += 1
            database.connection.commit()
        return successes, failures

    async def fetch_positions(
        self,
        database: WalletDatabase,
        addresses: Sequence[str],
        *,
        commit_batch: int = 50,
    ) -> tuple[int, int]:
        successes = 0
        failures = 0
        semaphore = asyncio.Semaphore(min(self.concurrency, 20))

        async def fetch(
            address: str,
        ) -> tuple[str, list[Mapping[str, Any]] | None, str | None]:
            async with semaphore:
                try:
                    positions: list[Mapping[str, Any]] = []
                    offset = 0
                    while True:
                        payload = await self.position_client.get_json(
                            f"{DATA_API}/positions",
                            params={
                                "user": address,
                                "sizeThreshold": 0,
                                "limit": 500,
                                "offset": offset,
                            },
                        )
                        if not isinstance(payload, list):
                            raise ValueError("positions endpoint did not return a list")
                        page = [item for item in payload if isinstance(item, Mapping)]
                        positions.extend(page)
                        if len(page) < 500:
                            break
                        offset += 500
                        if offset > 10_000:
                            raise ValueError(
                                "positions pagination exceeded documented offset cap"
                            )
                    return address, positions, None
                except Exception as exc:
                    error = f"{type(exc).__name__}: {exc}"[:1000]
                    return address, None, error

        for start in range(0, len(addresses), commit_batch):
            batch = addresses[start : start + commit_batch]
            results = await asyncio.gather(*(fetch(address) for address in batch))
            for address, positions, error in results:
                if error is None and positions is not None:
                    database.replace_positions(address, positions)
                    successes += 1
                else:
                    database.save_position_error(address, error or "unknown error")
                    failures += 1
            database.connection.commit()
        return successes, failures


def parse_total_value(payload: Any) -> str:
    if not isinstance(payload, list):
        raise ValueError("value endpoint did not return a list")
    total = Decimal(0)
    for item in payload:
        if not isinstance(item, Mapping):
            raise ValueError("value endpoint returned a non-object item")
        try:
            total += Decimal(str(item.get("value", "0")))
        except InvalidOperation as exc:
            raise ValueError("value endpoint returned an invalid decimal") from exc
    return format(total, "f")
