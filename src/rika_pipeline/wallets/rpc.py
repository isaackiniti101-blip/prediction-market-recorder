from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

import aiohttp

from ..backoff import ExponentialBackoff
from ..rate_limit import TokenBucket
from .db import WalletDatabase, normalize_address

ZERO_ADDRESS = "0x" + "0" * 40
CTF_ADDRESS = "0x4d97dcd97ec945f40cf65f87097ace5ea0476045"
TRANSFER_TOPICS = (
    "0xc3d58168c5ae7397731d063d5bbf3d657854427343f4c083240f7aacaa2d0f62",
    "0x4a39dc06d4c0dbc64b70af90fd698a233a518aa5d07e595d983b8c0526c8f7fb",
)


class RpcError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class EnumerationResult:
    from_block: int
    to_block: int
    log_count: int
    distinct_wallets_seen: int


class PolygonHolderEnumerator:
    def __init__(
        self,
        rpc_url: str,
        *,
        contract: str = CTF_ADDRESS,
        requests_per_second: float = 4.0,
        timeout_seconds: float = 45.0,
    ) -> None:
        self.rpc_url = rpc_url
        self.contract = normalize_address(contract)
        self.bucket = TokenBucket(requests_per_second)
        self.timeout = aiohttp.ClientTimeout(total=timeout_seconds)
        self.session: aiohttp.ClientSession | None = None
        self._request_id = 0

    async def __aenter__(self) -> PolygonHolderEnumerator:
        self.session = aiohttp.ClientSession(
            timeout=self.timeout,
            headers={"User-Agent": "rika-wallet-index/0.1"},
        )
        return self

    async def __aexit__(self, *_: object) -> None:
        if self.session is not None:
            await self.session.close()

    async def rpc(self, method: str, params: list[Any], attempts: int = 6) -> Any:
        if self.session is None:
            raise RuntimeError("enumerator must be used as an async context manager")
        backoff = ExponentialBackoff()
        for attempt in range(attempts):
            await self.bucket.acquire()
            self._request_id += 1
            try:
                async with self.session.post(
                    self.rpc_url,
                    json={
                        "jsonrpc": "2.0",
                        "id": self._request_id,
                        "method": method,
                        "params": params,
                    },
                ) as response:
                    payload = await response.json(content_type=None)
                    if response.status == 429 or response.status >= 500:
                        if attempt + 1 == attempts:
                            response.raise_for_status()
                        await asyncio.sleep(backoff.next_delay())
                        continue
                    if "error" in payload:
                        raise RpcError(
                            f"HTTP {response.status}: {payload['error']}"
                        )
                    response.raise_for_status()
                    return payload.get("result")
            except RpcError:
                raise
            except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
                if attempt + 1 == attempts:
                    raise RpcError(
                        f"{method} failed after {attempts} attempts: "
                        f"{type(exc).__name__}"
                    ) from exc
                await asyncio.sleep(backoff.next_delay())
        raise AssertionError("unreachable")

    async def latest_block(self) -> int:
        return int(await self.rpc("eth_blockNumber", []), 16)

    async def transfer_topics(self) -> list[str]:
        return list(TRANSFER_TOPICS)

    async def logs(
        self, from_block: int, to_block: int, topics: list[str]
    ) -> list[dict[str, Any]]:
        result = await self.rpc(
            "eth_getLogs",
            [
                {
                    "address": self.contract,
                    "fromBlock": hex(from_block),
                    "toBlock": hex(to_block),
                    "topics": [topics],
                }
            ],
            attempts=3,
        )
        if not isinstance(result, list):
            raise RpcError("eth_getLogs did not return a list")
        return result

    async def enumerate(
        self,
        database: WalletDatabase,
        *,
        from_block: int,
        to_block: int,
        chunk_size: int = 25_000,
        min_chunk_size: int = 100,
        max_chunks: int | None = None,
        checkpoint_name: str = "ctf_next_block",
    ) -> EnumerationResult:
        topics = await self.transfer_topics()
        current = from_block
        chunks = 0
        total_logs = 0
        distinct: set[str] = set()
        active_chunk = chunk_size
        while current <= to_block and (max_chunks is None or chunks < max_chunks):
            end = min(to_block, current + active_chunk - 1)
            try:
                logs = await self.logs(current, end, topics)
            except RpcError:
                if active_chunk <= min_chunk_size:
                    raise
                active_chunk = max(min_chunk_size, active_chunk // 2)
                continue
            by_block: dict[int, set[str]] = {}
            for event in logs:
                block = int(str(event["blockNumber"]), 16)
                addresses = transfer_participants(event)
                by_block.setdefault(block, set()).update(addresses)
                distinct.update(addresses)
            for block, addresses in by_block.items():
                database.add_wallets(
                    addresses,
                    source="ctf_transfer",
                    block_number=block,
                    commit=False,
                )
            total_logs += len(logs)
            current = end + 1
            database.set_checkpoint(checkpoint_name, current)
            chunks += 1
            if len(logs) < 1_000 and active_chunk < chunk_size:
                active_chunk = min(chunk_size, active_chunk * 2)
        return EnumerationResult(from_block, current - 1, total_logs, len(distinct))


def transfer_participants(event: dict[str, Any]) -> set[str]:
    topics = event.get("topics")
    if not isinstance(topics, list) or len(topics) < 4:
        raise ValueError("ERC-1155 transfer log has fewer than four topics")
    participants: set[str] = set()
    for topic in (topics[2], topics[3]):
        if not isinstance(topic, str) or len(topic) != 66:
            raise ValueError("invalid indexed address topic")
        address = normalize_address("0x" + topic[-40:])
        if address != ZERO_ADDRESS:
            participants.add(address)
    return participants
