from __future__ import annotations

import base64
import hashlib
import statistics
from collections import defaultdict, deque
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True, slots=True)
class RegionalComparison:
    common_frames: int
    first_only: int
    second_only: int
    first_wins: int
    second_wins: int
    ties: int
    first_minus_second_ms_median: float | None
    first_minus_second_ms_p05: float | None
    first_minus_second_ms_p95: float | None


def frame_key(record: Mapping[str, Any]) -> tuple[Any, ...]:
    payload = base64.b64decode(record["payload_b64"], validate=True)
    return (
        record.get("venue"),
        record.get("kind"),
        record.get("market_id"),
        record.get("asset_id"),
        record.get("venue_ts_ns"),
        hashlib.sha256(payload).digest(),
    )


def compare_regions(
    first: Iterable[Mapping[str, Any]],
    second: Iterable[Mapping[str, Any]],
) -> RegionalComparison:
    second_times: dict[tuple[Any, ...], deque[int]] = defaultdict(deque)
    second_count = 0
    for record in second:
        second_times[frame_key(record)].append(int(record["received_wall_ns"]))
        second_count += 1

    deltas_ms: list[float] = []
    first_count = 0
    for record in first:
        first_count += 1
        matches = second_times.get(frame_key(record))
        if not matches:
            continue
        second_ns = matches.popleft()
        deltas_ms.append((int(record["received_wall_ns"]) - second_ns) / 1_000_000)

    unmatched_second = sum(len(values) for values in second_times.values())
    common = len(deltas_ms)
    ordered = sorted(deltas_ms)
    return RegionalComparison(
        common_frames=common,
        first_only=first_count - common,
        second_only=unmatched_second,
        first_wins=sum(delta < 0 for delta in deltas_ms),
        second_wins=sum(delta > 0 for delta in deltas_ms),
        ties=sum(delta == 0 for delta in deltas_ms),
        first_minus_second_ms_median=statistics.median(ordered) if ordered else None,
        first_minus_second_ms_p05=_percentile(ordered, 0.05),
        first_minus_second_ms_p95=_percentile(ordered, 0.95),
    )


def _percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    index = min(len(values) - 1, max(0, round((len(values) - 1) * fraction)))
    return values[index]
