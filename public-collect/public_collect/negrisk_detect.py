"""Detect NegRisk all-YES complete bags from Polymarket position rows."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable, Mapping, Sequence


def days_until(end_date: str | None, *, now: datetime | None = None) -> float | None:
    """Return fractional days from ``now`` until ``end_date``, if parseable."""
    if not end_date:
        return None
    text = str(end_date).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        when = datetime.fromisoformat(text)
    except ValueError:
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    current = now or datetime.now(timezone.utc)
    return (when - current).total_seconds() / 86400.0


def _decimal(value: Any) -> Decimal:
    if value is None:
        return Decimal(0)
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return Decimal(0)


def _is_yes_outcome(outcome: Any, outcome_index: Any) -> bool:
    text = str(outcome or "").strip().lower()
    if text == "yes":
        return True
    if text in {"no", "under", "over"}:
        return False
    # NegRisk binary legs are Yes/No; reject non-Yes labels.
    if outcome_index is not None:
        try:
            return int(outcome_index) == 0 and text not in {"no"}
        except (TypeError, ValueError):
            pass
    return False


@dataclass(frozen=True)
class NegRiskEventSpec:
    """One NegRisk event and its YES token / condition legs."""

    event_slug: str
    event_title: str
    yes_assets: tuple[str, ...]
    condition_ids: tuple[str, ...]
    market_titles: tuple[str, ...]
    end_date: str | None = None
    volume_24hr: float | None = None

    @property
    def n_outcomes(self) -> int:
        return len(self.yes_assets)


@dataclass(frozen=True)
class YesBag:
    wallet: str
    event_slug: str
    event_title: str
    n_outcomes: int
    matched_q: Decimal
    cost: Decimal
    floor: Decimal
    edge: Decimal
    mark_value: Decimal
    legs: tuple[dict[str, Any], ...]
    end_date: str | None = None
    days_to_end: float | None = None

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        for key in ("matched_q", "cost", "floor", "edge", "mark_value"):
            payload[key] = str(payload[key])
        return payload


def event_spec_from_gamma(event: Mapping[str, Any]) -> NegRiskEventSpec | None:
    """Build a NegRisk YES-leg spec from a Gamma event object."""
    if not event.get("negRisk"):
        return None
    markets = event.get("markets") or []
    yes_assets: list[str] = []
    condition_ids: list[str] = []
    titles: list[str] = []
    for market in markets:
        if not isinstance(market, Mapping):
            continue
        if market.get("closed") and not market.get("active"):
            # Still include resolved markets for historical bag detection when
            # positions remain; closed alone is not an exclusion.
            pass
        outcomes_raw = market.get("outcomes")
        tokens_raw = market.get("clobTokenIds")
        try:
            outcomes = (
                json.loads(outcomes_raw)
                if isinstance(outcomes_raw, str)
                else list(outcomes_raw or [])
            )
            tokens = (
                json.loads(tokens_raw)
                if isinstance(tokens_raw, str)
                else list(tokens_raw or [])
            )
        except Exception:
            continue
        if len(outcomes) != len(tokens):
            continue
        yes_token = None
        for outcome, token in zip(outcomes, tokens):
            if str(outcome).strip().lower() == "yes":
                yes_token = str(token)
                break
        if yes_token is None:
            continue
        condition_id = str(market.get("conditionId") or "")
        if not condition_id:
            continue
        yes_assets.append(yes_token)
        condition_ids.append(condition_id)
        titles.append(str(market.get("question") or market.get("slug") or ""))
    if len(yes_assets) < 3:
        return None
    end_date = event.get("endDate") or event.get("end_date") or event.get("endDateIso")
    volume_raw = event.get("volume24hr") or event.get("volume24hrClob") or event.get(
        "volume"
    )
    try:
        volume_24hr = float(volume_raw) if volume_raw is not None else None
    except (TypeError, ValueError):
        volume_24hr = None
    return NegRiskEventSpec(
        event_slug=str(event.get("slug") or event.get("id") or ""),
        event_title=str(event.get("title") or event.get("slug") or ""),
        yes_assets=tuple(yes_assets),
        condition_ids=tuple(condition_ids),
        market_titles=tuple(titles),
        end_date=str(end_date) if end_date else None,
        volume_24hr=volume_24hr,
    )


def detect_yes_bags(
    wallet: str,
    positions: Sequence[Mapping[str, Any]],
    events: Sequence[NegRiskEventSpec],
    *,
    minimum_q: Decimal = Decimal("1"),
    require_edge: bool = False,
) -> list[YesBag]:
    """Return complete all-YES bags for ``wallet`` across ``events``.

    A bag exists when the wallet holds positive YES size on every outcome and
    ``min(sizes) >= minimum_q``. Cost uses each leg's ``avgPrice * matched_q``
    when available, else ``initialValue`` scaled by ``matched_q / size``.
    """
    by_asset: dict[str, Mapping[str, Any]] = {}
    for row in positions:
        asset = str(row.get("asset") or "")
        if not asset:
            continue
        if not _is_yes_outcome(row.get("outcome"), row.get("outcomeIndex")):
            continue
        if not bool(row.get("negativeRisk")):
            # Prefer explicit NegRisk flag when present; still allow match via
            # event membership if the flag is missing.
            pass
        by_asset[asset] = row

    bags: list[YesBag] = []
    for event in events:
        legs: list[Mapping[str, Any]] = []
        sizes: list[Decimal] = []
        for asset in event.yes_assets:
            row = by_asset.get(asset)
            if row is None:
                legs = []
                break
            # If API marks negativeRisk=false, skip unless all legs are present
            # in this NegRisk event (event membership is authoritative).
            size = _decimal(row.get("size"))
            if size <= 0:
                legs = []
                break
            legs.append(row)
            sizes.append(size)
        if not legs or len(legs) != event.n_outcomes:
            continue
        matched_q = min(sizes)
        if matched_q < minimum_q:
            continue
        cost = Decimal(0)
        mark = Decimal(0)
        leg_summaries: list[dict[str, Any]] = []
        for row, size in zip(legs, sizes, strict=True):
            avg = _decimal(row.get("avgPrice"))
            if avg > 0:
                leg_cost = avg * matched_q
            else:
                initial = _decimal(row.get("initialValue"))
                leg_cost = (
                    initial * matched_q / size if size > 0 and initial > 0 else Decimal(0)
                )
            cur = _decimal(row.get("currentValue"))
            leg_mark = cur * matched_q / size if size > 0 and cur > 0 else Decimal(0)
            cost += leg_cost
            mark += leg_mark
            leg_summaries.append(
                {
                    "asset": str(row.get("asset")),
                    "condition_id": str(row.get("conditionId") or ""),
                    "title": str(row.get("title") or ""),
                    "size": str(size),
                    "matched_q": str(matched_q),
                    "avg_price": str(avg),
                    "leg_cost": str(leg_cost),
                    "leg_mark": str(leg_mark),
                }
            )
        floor = matched_q
        edge = floor - cost
        if require_edge and edge <= 0:
            continue
        bags.append(
            YesBag(
                wallet=wallet,
                event_slug=event.event_slug,
                event_title=event.event_title,
                n_outcomes=event.n_outcomes,
                matched_q=matched_q,
                cost=cost,
                floor=floor,
                edge=edge,
                mark_value=mark,
                legs=tuple(leg_summaries),
                end_date=event.end_date,
                days_to_end=days_until(event.end_date),
            )
        )
    return bags


def classify_exit_from_activity(
    activity: Iterable[Mapping[str, Any]],
    *,
    yes_assets: Sequence[str],
) -> str:
    """Coarse exit label from a bounded activity window.

    - ``sold`` if any TRADE SELL on a bag YES asset
    - ``redeemed`` if any REDEEM on a bag YES asset
    - ``open`` if only BUY / unrelated activity
    - ``unknown`` if activity empty
    """
    assets = {str(a) for a in yes_assets}
    saw_relevant = False
    sold = False
    redeemed = False
    for row in activity:
        asset = str(row.get("asset") or "")
        if not asset or asset not in assets:
            # Only attribute exits to bag legs. Unrelated REDEEM/SELL rows must
            # not classify the NegRisk YES bag.
            continue
        typ = str(row.get("type") or "").upper()
        side = str(row.get("side") or "").upper()
        if typ == "TRADE" and side == "SELL":
            sold = True
            saw_relevant = True
        elif typ == "REDEEM":
            redeemed = True
            saw_relevant = True
        elif typ == "TRADE" and side == "BUY":
            saw_relevant = True
    if sold:
        return "sold"
    if redeemed:
        return "redeemed"
    if saw_relevant:
        return "open"
    return "unknown"
