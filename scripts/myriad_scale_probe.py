"""Read-only scale probe for Myriad's public Centrifugo market-data feed."""

from __future__ import annotations

import argparse
import asyncio
import json
import statistics
import time
from collections import Counter

from rika_pipeline.adapters.myriad import MyriadAdapter
from rika_pipeline.models import RawMarketEvent
from rika_pipeline.normalizers import normalize


async def run(markets: int, duration_seconds: float) -> None:
    adapter = MyriadAdapter(max_markets_per_venue=markets)
    discovered = await adapter.discover()
    stop = asyncio.Event()
    events: list[RawMarketEvent] = []

    async def emit(event: RawMarketEvent) -> None:
        events.append(event)

    started = time.monotonic()
    task = asyncio.create_task(adapter.run(emit, stop))
    try:
        await asyncio.sleep(duration_seconds)
    finally:
        stop.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await adapter.close()

    websocket = [event for event in events if event.metadata.get("source") == "websocket"]
    publications = [event for event in websocket if event.metadata.get("channel")]
    lags_ms = [
        (event.received_wall_ns - event.venue_ts_ns) / 1_000_000
        for event in publications
        if event.venue_ts_ns is not None and event.received_wall_ns >= event.venue_ts_ns
    ]
    errors = [
        event.payload.decode("utf-8", errors="replace")
        for event in websocket
        if b'"error"' in event.payload
    ]
    normalized = [book for event in events for book in normalize(event)]
    output = {
        "requested_markets": markets,
        "discovered_markets": len(discovered),
        "duration_seconds": time.monotonic() - started,
        "events": len(events),
        "websocket_publications": len(publications),
        "websocket_errors": len(errors),
        "first_websocket_error": errors[0] if errors else None,
        "rest_snapshots": sum(
            event.metadata.get("source") == "rest_snapshot" for event in events
        ),
        "unique_websocket_markets": len(
            {event.market_id for event in publications if event.market_id is not None}
        ),
        "kinds": dict(Counter(event.kind.value for event in events)),
        "channels": dict(
            Counter(str(event.metadata.get("channel")).split(":", 1)[0] for event in publications)
        ),
        "sequence_gaps": sum(event.metadata.get("sequence_gap") is True for event in events),
        "normalized_books": len(normalized),
        "lag_ms_median": statistics.median(lags_ms) if lags_ms else None,
        "lag_ms_p95": percentile(lags_ms, 0.95),
        "lag_ms_max": max(lags_ms) if lags_ms else None,
    }
    print(json.dumps(output, sort_keys=True))


def percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, round((len(ordered) - 1) * fraction)))
    return ordered[index]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--markets", type=int, default=127)
    parser.add_argument("--seconds", type=float, default=30)
    args = parser.parse_args()
    asyncio.run(run(args.markets, args.seconds))


if __name__ == "__main__":
    main()
