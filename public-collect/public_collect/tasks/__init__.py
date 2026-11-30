from __future__ import annotations

from .kalshi_markets import KalshiMarketsTask
from .polymarket_combinatorial import PolymarketCombinatorialTask
from .polymarket_events import PolymarketEventsTask
from .polymarket_negrisk_bags import PolymarketNegriskBagsTask

REGISTRY: dict[str, object] = {
    PolymarketEventsTask.name: PolymarketEventsTask(),
    PolymarketCombinatorialTask.name: PolymarketCombinatorialTask(),
    PolymarketNegriskBagsTask.name: PolymarketNegriskBagsTask(),
    KalshiMarketsTask.name: KalshiMarketsTask(),
}


def get_task(name: str) -> object:
    try:
        return REGISTRY[name]
    except KeyError as exc:
        known = ", ".join(sorted(REGISTRY))
        raise KeyError(f"unknown task {name!r}; known: {known}") from exc
