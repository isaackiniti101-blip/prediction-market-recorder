from __future__ import annotations

from decimal import Decimal

from rika_pipeline.wallets.db import WalletDatabase
from rika_pipeline.wallets.matcher import match_all

WALLET = "0x" + "12" * 20


def _position(
    asset: str,
    condition: str,
    outcome: str,
    size: str,
    price: str,
) -> dict[str, str]:
    return {
        "asset": asset,
        "conditionId": condition,
        "outcome": outcome,
        "size": size,
        "avgPrice": price,
    }


def test_subset_match_calculates_floor_and_estimated_cost(
    tmp_path,
) -> None:
    with WalletDatabase(tmp_path / "wallets.sqlite3") as database:
        database.add_wallets([WALLET], source="test")
        database.replace_positions(
            WALLET,
            [
                _position("w-no", "w", "No", "12000", "0.42"),
                _position("g-yes", "g", "Yes", "15000", "0.53"),
            ],
        )
        database.import_relationships(
            [
                {
                    "relation_id": "w-subset-g",
                    "kind": "subset",
                    "status": "certified",
                    "payload": {
                        "antecedent": {
                            "yes_token_id": "w-yes",
                            "no_token_id": "w-no",
                        },
                        "consequent": {
                            "yes_token_id": "g-yes",
                            "no_token_id": "g-no",
                        },
                    },
                }
            ],
            source="test",
        )
        assert (
            match_all(database, minimum_floor=Decimal("10000")) == 1
        )
        match = database.connection.execute(
            "SELECT * FROM basket_matches"
        ).fetchone()
        assert match["floor_value"] == "12000"
        assert match["estimated_cost"] == "11400.00"
        assert match["estimated_gross_profit"] == "600.00"
        assert match["operational_status"] == "certified_floor"


def test_candidate_relationship_never_produces_match(tmp_path) -> None:
    with WalletDatabase(tmp_path / "wallets.sqlite3") as database:
        database.add_wallets([WALLET], source="test")
        database.replace_positions(
            WALLET,
            [
                _position("w-no", "w", "No", "12000", "0.42"),
                _position("g-yes", "g", "Yes", "15000", "0.53"),
            ],
        )
        database.import_relationships(
            [
                {
                    "relation_id": "unreviewed",
                    "kind": "subset",
                    "status": "candidate",
                    "payload": {
                        "antecedent": {
                            "yes_token_id": "w-yes",
                            "no_token_id": "w-no",
                        },
                        "consequent": {
                            "yes_token_id": "g-yes",
                            "no_token_id": "g-no",
                        },
                    },
                }
            ],
            source="test",
        )
        assert match_all(database) == 0


def test_same_contract_complete_set_is_platform_declared(
    tmp_path,
) -> None:
    with WalletDatabase(tmp_path / "wallets.sqlite3") as database:
        database.add_wallets([WALLET], source="test")
        database.replace_positions(
            WALLET,
            [
                _position("yes", "condition", "Yes", "10", "0.40"),
                _position("no", "condition", "No", "8", "0.55"),
            ],
        )
        assert match_all(database) == 1
        match = database.connection.execute(
            "SELECT * FROM basket_matches"
        ).fetchone()
        assert match["relation_status"] == "platform_declared"
        assert match["floor_value"] == "8"
        assert match["estimated_gross_profit"] == "0.40"
        assert match["operational_status"] == "held_only"
        assert database.match_summary()["wallets"] == 1
        assert database.match_summary()["same_contract"] == 1


def test_same_contract_complete_set_can_be_excluded(tmp_path) -> None:
    with WalletDatabase(tmp_path / "wallets.sqlite3") as database:
        database.add_wallets([WALLET], source="test")
        database.replace_positions(
            WALLET,
            [
                _position("yes", "condition", "Yes", "10", "0.40"),
                _position("no", "condition", "No", "8", "0.55"),
            ],
        )
        assert match_all(database, include_same_contract=False) == 0
        assert database.stats()["basket_matches"] == 0
