#!/usr/bin/env bash
set -euo pipefail

/opt/rika/venv/bin/python - <<'PY'
from __future__ import annotations

import json
import math
import pathlib
from collections import Counter
from typing import Any

from rika_pipeline.replay import iter_segment


SAMPLE = pathlib.Path("/tmp/rika-live-sample-v1.ndjson.zst")


def nonnegative_int(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        parsed = int(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if parsed >= 0 else None


def percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    position = (len(ordered) - 1) * fraction
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    weight = position - lower
    return ordered[lower] * (1 - weight) + ordered[upper] * weight


def add_string(target: set[str], value: Any) -> None:
    if isinstance(value, str) and value:
        target.add(value)


assert SAMPLE.is_file(), f"sample segment not found: {SAMPLE}"
records = 0
market_ids: set[str] = set()
asset_ids: set[str] = set()
kind_counts: Counter[str] = Counter()
fresh = 0
stale_or_unsynced = 0
with_unsynced_assets = 0
receive_times: list[int] = []
venue_lags_ms: list[float] = []

for record in iter_segment(SAMPLE):
    records += 1
    add_string(market_ids, record.get("market_id"))
    add_string(asset_ids, record.get("asset_id"))
    kind = record.get("kind")
    kind_counts[str(kind) if kind is not None else "unknown"] += 1

    metadata = record.get("metadata")
    if isinstance(metadata, dict):
        for market_id in metadata.get("market_ids", ()):
            add_string(market_ids, market_id)
        for asset_id in metadata.get("asset_ids", ()):
            add_string(asset_ids, asset_id)
        if "book_fresh" in metadata:
            if metadata["book_fresh"] is True:
                fresh += 1
            else:
                stale_or_unsynced += 1
            unsynced_assets = metadata.get("unsynced_assets")
            if isinstance(unsynced_assets, (list, tuple)) and unsynced_assets:
                with_unsynced_assets += 1

    received_wall_ns = nonnegative_int(record.get("received_wall_ns"))
    if received_wall_ns is not None:
        receive_times.append(received_wall_ns)
        venue_ts_ns = nonnegative_int(record.get("venue_ts_ns"))
        if venue_ts_ns is not None and received_wall_ns >= venue_ts_ns:
            venue_lags_ms.append((received_wall_ns - venue_ts_ns) / 1_000_000)

assert records > 0, "sample segment contains no records"
receive_gaps_ms = [
    (later - earlier) / 1_000_000
    for earlier, later in zip(receive_times, receive_times[1:], strict=False)
    if later >= earlier
]
receive_span_seconds = (
    (max(receive_times) - min(receive_times)) / 1_000_000_000
    if receive_times
    else None
)

print(
    json.dumps(
        {
            "records": records,
            "unique_market_ids": len(market_ids),
            "unique_assets": len(asset_ids),
            "kind_counts": dict(sorted(kind_counts.items())),
            "freshness": {
                "fresh": fresh,
                "stale_or_unsynced": stale_or_unsynced,
                "with_unsynced_assets": with_unsynced_assets,
            },
            "receive_span_seconds": receive_span_seconds,
            "receive_gap_ms": {
                "p50": percentile(receive_gaps_ms, 0.50),
                "p95": percentile(receive_gaps_ms, 0.95),
                "p99": percentile(receive_gaps_ms, 0.99),
                "max": max(receive_gaps_ms) if receive_gaps_ms else None,
            },
            "venue_lag_ms": {
                "p50": percentile(venue_lags_ms, 0.50),
                "p95": percentile(venue_lags_ms, 0.95),
                "p99": percentile(venue_lags_ms, 0.99),
            },
        },
        sort_keys=True,
    )
)
PY
