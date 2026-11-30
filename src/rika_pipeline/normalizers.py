from __future__ import annotations

from typing import Any

from ._core_normalizers import normalize as _normalize_core
from .models import NormalizedBookEvent, RawMarketEvent
from .myriad_normalizer import normalize_myriad


def normalize(event: RawMarketEvent) -> list[NormalizedBookEvent]:
    if event.venue == "myriad":
        return normalize_myriad(event)
    return _normalize_core(event)


def normalize_record(record: dict[str, Any]) -> list[NormalizedBookEvent]:
    return normalize(RawMarketEvent.from_record(record))
