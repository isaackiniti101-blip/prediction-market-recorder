"""Run four Polymarket market shards concurrently in one process for validation."""

from __future__ import annotations

import asyncio
import json
import statistics
from dataclasses import dataclass, field

import aiohttp

from rika_pipeline.adapters.polymarket import PolymarketAdapter
from rika_pipeline.models import RawMarketEvent


@dataclass(slots=True)
class ShardStats:
    frames: int = 0
    bytes: int = 0
    snapshots: set[str] = field(default_factory=set)
    lags_ms: list[float] = field(default_factory=list)


async def main_async(markets: int, shard_count: int, duration: float) -> None:
    adapters = [
        PolymarketAdapter(
            crypto_only=True,
            max_markets_per_venue=markets,
            shard_count=shard_count,
            shard_index=index,
        )
        for index in range(shard_count)
    ]
    discovered = await asyncio.gather(*(adapter.discover() for adapter in adapters))
    market_sets = [{subscription.market_id for subscription in group} for group in discovered]
    combined = set().union(*market_sets)
    if len(combined) != markets or sum(map(len, market_sets)) != markets:
        raise RuntimeError("parallel shards are not a disjoint partition of the selected universe")

    stats = [ShardStats() for _ in range(shard_count)]
    stops = [asyncio.Event() for _ in range(shard_count)]
    tasks: list[asyncio.Task[None]] = []
    try:
        for index, (adapter, subscriptions) in enumerate(zip(adapters, discovered, strict=True)):
            adapter._session = aiohttp.ClientSession(  # noqa: SLF001 - intentional canary
                timeout=aiohttp.ClientTimeout(total=None, sock_connect=20, sock_read=None)
            )
            assets = [asset for subscription in subscriptions for asset in subscription.asset_ids]

            async def emit(event: RawMarketEvent, *, shard: int = index) -> None:
                received = stats[shard]
                received.frames += 1
                received.bytes += len(event.payload)
                if event.metadata.get("full_replacement"):
                    received.snapshots.update(event.metadata.get("asset_ids", ()))
                if event.venue_ts_ns is not None:
                    received.lags_ms.append(
                        (event.received_wall_ns - event.venue_ts_ns) / 1_000_000
                    )

            tasks.append(
                asyncio.create_task(
                    adapter._run_connection(  # noqa: SLF001 - intentional canary
                        assets,
                        emit,
                        stops[index],
                        shard_index=index,
                        custom_feature_enabled=index == 0,
                    )
                )
            )
        await asyncio.sleep(duration)
    finally:
        for stop in stops:
            stop.set()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.gather(*(adapter.close() for adapter in adapters), return_exceptions=True)

    output = {
        "markets": markets,
        "shard_count": shard_count,
        "duration_seconds": duration,
        "market_distribution": [len(values) for values in market_sets],
        "shards": [
            {
                "shard_index": index,
                "frames": shard.frames,
                "frames_per_second": shard.frames / duration,
                "payload_mib": shard.bytes / (1024 * 1024),
                "snapshot_assets": len(shard.snapshots),
                "lag_ms_median": statistics.median(shard.lags_ms) if shard.lags_ms else None,
                "lag_ms_p95": percentile(shard.lags_ms, 0.95),
                "lag_ms_max": max(shard.lags_ms) if shard.lags_ms else None,
            }
            for index, shard in enumerate(stats)
        ],
    }
    print(json.dumps(output, indent=2))


def percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, round((len(ordered) - 1) * fraction)))
    return ordered[index]


if __name__ == "__main__":
    asyncio.run(main_async(markets=200, shard_count=4, duration=20))
