from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .db import WalletDatabase, normalize_address
from .rpc import EnumerationResult, PolygonHolderEnumerator, RpcError

DEPOSIT_FACTORY = "0x00000000000fb5c9adea0298d729a0cb3823cc07"
SAFE_FACTORY = "0xaacfeea03eb1561c4e67d661e40682bd20e3541b"


@dataclass(frozen=True, slots=True)
class FactorySpec:
    name: str
    address: str
    topic: str
    wallet_location: str


FACTORIES = {
    "deposit": FactorySpec(
        name="deposit",
        address=DEPOSIT_FACTORY,
        topic=(
            "0x7441de0ad639fe5d2bf1c22447715a0528b682385736bb40"
            "ae8dd92555eb8276"
        ),
        # WalletDeployed(address owner,address wallet,bytes32 salt,address beacon)
        wallet_location="topic:2",
    ),
    "safe": FactorySpec(
        name="safe",
        address=SAFE_FACTORY,
        topic=(
            "0x4f51faf6c4561ff95f067657e43439f0f856d97c04d9ec907"
            "0a6199ad418e235"
        ),
        # ProxyCreation(address proxy,address singleton)
        wallet_location="data:0",
    ),
}


class FactoryWalletEnumerator(PolygonHolderEnumerator):
    async def deployment_block(
        self, address: str, *, latest_block: int
    ) -> int:
        address = normalize_address(address)
        low = 0
        high = latest_block
        while low < high:
            middle = (low + high) // 2
            code = await self.rpc("eth_getCode", [address, hex(middle)])
            if isinstance(code, str) and code not in {"0x", "0x0"}:
                high = middle
            else:
                low = middle + 1
        code = await self.rpc("eth_getCode", [address, hex(low)])
        if not isinstance(code, str) or code in {"0x", "0x0"}:
            raise RpcError(f"factory {address} has no code by block {latest_block}")
        return low

    async def factory_logs(
        self, spec: FactorySpec, from_block: int, to_block: int
    ) -> list[dict[str, Any]]:
        result = await self.rpc(
            "eth_getLogs",
            [
                {
                    "address": spec.address,
                    "fromBlock": hex(from_block),
                    "toBlock": hex(to_block),
                    "topics": [spec.topic],
                }
            ],
            attempts=3,
        )
        if not isinstance(result, list):
            raise RpcError("eth_getLogs did not return a list")
        return result

    async def enumerate_factory(
        self,
        database: WalletDatabase,
        spec: FactorySpec,
        *,
        from_block: int,
        to_block: int,
        chunk_size: int = 500_000,
        min_chunk_size: int = 100,
        max_chunks: int | None = None,
    ) -> EnumerationResult:
        current = from_block
        chunks = 0
        total_logs = 0
        distinct: set[str] = set()
        active_chunk = chunk_size
        checkpoint_name = f"factory:{spec.name}:next_block"
        while current <= to_block and (
            max_chunks is None or chunks < max_chunks
        ):
            end = min(to_block, current + active_chunk - 1)
            try:
                logs = await self.factory_logs(spec, current, end)
            except RpcError:
                if active_chunk <= min_chunk_size:
                    raise
                active_chunk = max(min_chunk_size, active_chunk // 2)
                continue
            by_block: dict[int, set[str]] = {}
            for event in logs:
                block = int(str(event["blockNumber"]), 16)
                wallet = extract_factory_wallet(event, spec)
                by_block.setdefault(block, set()).add(wallet)
                distinct.add(wallet)
            for block, wallets in by_block.items():
                database.add_wallets(
                    wallets,
                    source=f"{spec.name}_factory",
                    block_number=block,
                    commit=False,
                )
            total_logs += len(logs)
            current = end + 1
            database.set_checkpoint(checkpoint_name, current)
            chunks += 1
            if len(logs) < 10_000 and active_chunk < chunk_size:
                active_chunk = min(chunk_size, active_chunk * 2)
        return EnumerationResult(
            from_block, current - 1, total_logs, len(distinct)
        )


def extract_factory_wallet(
    event: dict[str, Any], spec: FactorySpec
) -> str:
    location, index_text = spec.wallet_location.split(":", 1)
    index = int(index_text)
    if location == "topic":
        topics = event.get("topics")
        if not isinstance(topics, list) or len(topics) <= index:
            raise ValueError("factory event lacks configured wallet topic")
        word = topics[index]
    elif location == "data":
        data = event.get("data")
        if not isinstance(data, str) or not data.startswith("0x"):
            raise ValueError("factory event has invalid data")
        encoded = data[2:]
        start = index * 64
        word = "0x" + encoded[start : start + 64]
    else:
        raise ValueError(f"unsupported wallet location: {location}")
    if not isinstance(word, str) or len(word) != 66:
        raise ValueError("factory wallet word is not 32 bytes")
    return normalize_address("0x" + word[-40:])
