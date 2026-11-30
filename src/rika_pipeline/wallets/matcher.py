from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from decimal import Decimal, InvalidOperation
from typing import Any

from .db import WalletDatabase

USABLE_RELATION_STATUSES = ("certified", "platform_declared")


def match_all(
    database: WalletDatabase,
    *,
    minimum_floor: Decimal = Decimal(0),
    include_same_contract: bool = True,
) -> int:
    relationships = [
        {
            "relation_id": str(row["relation_id"]),
            "kind": str(row["kind"]),
            "status": str(row["status"]),
            "payload": json.loads(str(row["payload_json"])),
        }
        for row in database.relationships(USABLE_RELATION_STATUSES)
    ]
    count = 0
    for address in database.wallets_with_positions():
        positions = database.positions_for(address)
        matches = match_wallet(
            positions,
            relationships,
            minimum_floor=minimum_floor,
            include_same_contract=include_same_contract,
        )
        database.replace_matches(address, matches)
        count += len(matches)
    database.connection.commit()
    return count


def match_wallet(
    positions: list[Any],
    relationships: list[dict[str, Any]],
    *,
    minimum_floor: Decimal = Decimal(0),
    include_same_contract: bool = True,
) -> list[dict[str, Any]]:
    by_asset = {
        str(row["asset_id"]): row
        for row in positions
        if _decimal(row["size"]) > 0
    }
    matches = (
        _same_contract_matches(positions, minimum_floor)
        if include_same_contract
        else []
    )
    for relation in relationships:
        payload = relation["payload"]
        if relation["kind"] == "subset":
            antecedent = payload["antecedent"]
            consequent = payload["consequent"]
            asset_ids = [
                str(
                    antecedent.get("opposite_token_id")
                    or antecedent["no_token_id"]
                ),
                str(
                    consequent.get("event_token_id")
                    or consequent["yes_token_id"]
                ),
            ]
        elif relation["kind"] == "exhaustive":
            asset_ids = [
                str(event["yes_token_id"]) for event in payload["events"]
            ]
        else:
            continue
        match = _match_assets(
            by_asset,
            asset_ids,
            relation_id=str(relation["relation_id"]),
            relation_status=str(relation["status"]),
            kind=str(relation["kind"]),
        )
        if (
            match is not None
            and _decimal(match["floor_value"]) >= minimum_floor
        ):
            matches.append(match)
    return matches


def _same_contract_matches(
    positions: list[Any], minimum_floor: Decimal
) -> list[dict[str, Any]]:
    grouped: dict[str, dict[str, Any]] = defaultdict(dict)
    for row in positions:
        condition = row["condition_id"]
        outcome_index = row["outcome_index"]
        if outcome_index in {0, 1}:
            outcome = "yes" if outcome_index == 0 else "no"
        else:
            outcome = str(row["outcome"] or "").strip().lower()
        if (
            condition
            and outcome in {"yes", "no"}
            and _decimal(row["size"]) > 0
        ):
            grouped[str(condition)][outcome] = row
    matches: list[dict[str, Any]] = []
    for condition, outcomes in grouped.items():
        if set(outcomes) != {"yes", "no"}:
            continue
        by_asset = {
            str(row["asset_id"]): row for row in outcomes.values()
        }
        asset_ids = [
            str(outcomes["yes"]["asset_id"]),
            str(outcomes["no"]["asset_id"]),
        ]
        match = _match_assets(
            by_asset,
            asset_ids,
            relation_id=f"same-contract:{condition}",
            relation_status="platform_declared",
            kind="same_contract_complete_set",
        )
        if (
            match is not None
            and _decimal(match["floor_value"]) >= minimum_floor
        ):
            matches.append(match)
    return matches


def _match_assets(
    by_asset: dict[str, Any],
    asset_ids: list[str],
    *,
    relation_id: str,
    relation_status: str,
    kind: str,
) -> dict[str, Any] | None:
    if not asset_ids or any(asset_id not in by_asset for asset_id in asset_ids):
        return None
    rows = [by_asset[asset_id] for asset_id in asset_ids]
    quantity = min(_decimal(row["size"]) for row in rows)
    if quantity <= 0:
        return None
    prices = [_optional_decimal(row["avg_price"]) for row in rows]
    if any(price is None for price in prices):
        estimated_cost = None
    else:
        estimated_cost = quantity * sum(
            (price for price in prices if price is not None), Decimal(0)
        )
    floor = quantity
    gross_profit = None if estimated_cost is None else floor - estimated_cost
    legs = [
        {
            "asset_id": str(row["asset_id"]),
            "matched_quantity": _format(quantity),
            "held_quantity": _format(_decimal(row["size"])),
            "avg_price": row["avg_price"],
            "condition_id": row["condition_id"],
            "outcome": row["outcome"],
            "mergeable": row["mergeable"],
            "redeemable": row["redeemable"],
            "negative_risk": row["negative_risk"],
            "end_date": row["end_date"],
        }
        for row in rows
    ]
    if kind == "same_contract_complete_set":
        if all(row["mergeable"] == 1 for row in rows):
            operational_status = "mergeable"
        elif all(row["redeemable"] == 1 for row in rows):
            operational_status = "redeemable"
        else:
            operational_status = "held_only"
    else:
        operational_status = "certified_floor"
    digest = hashlib.sha256(
        (relation_id + "\0" + "\0".join(sorted(asset_ids))).encode()
    ).hexdigest()
    return {
        "match_id": digest,
        "relation_id": relation_id,
        "relation_status": relation_status,
        "kind": kind,
        "quantity": _format(quantity),
        "floor_value": _format(floor),
        "estimated_cost": (
            None if estimated_cost is None else _format(estimated_cost)
        ),
        "estimated_gross_profit": (
            None if gross_profit is None else _format(gross_profit)
        ),
        "operational_status": operational_status,
        "legs": legs,
    }


def _decimal(value: Any) -> Decimal:
    try:
        return Decimal(str(value or "0"))
    except InvalidOperation as exc:
        raise ValueError(f"invalid decimal: {value!r}") from exc


def _optional_decimal(value: Any) -> Decimal | None:
    return None if value is None else _decimal(value)


def _format(value: Decimal) -> str:
    return format(value, "f")
