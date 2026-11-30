from __future__ import annotations

import argparse
import asyncio
import json
import time

from rika_pipeline.adapters.myriad import MyriadAdapter


async def probe(iterations: int) -> list[dict[str, int]]:
    adapter = MyriadAdapter(max_markets_per_venue=500)
    results: list[dict[str, int]] = []
    try:
        for iteration in range(1, iterations + 1):
            started_ns = time.time_ns()
            markets = await adapter.discover()
            unique = len({market.market_id for market in markets})
            if unique != len(markets):
                raise RuntimeError("Myriad discovery returned duplicate market IDs")
            results.append(
                {
                    "iteration": iteration,
                    "markets": len(markets),
                    "elapsed_ms": (time.time_ns() - started_ns) // 1_000_000,
                }
            )
    finally:
        await adapter.close()
    return results


def main() -> int:
    parser = argparse.ArgumentParser(description="Repeat Myriad all-market discovery")
    parser.add_argument("--iterations", type=int, default=5)
    args = parser.parse_args()
    if args.iterations <= 0:
        parser.error("--iterations must be positive")
    print(json.dumps(asyncio.run(probe(args.iterations)), sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
