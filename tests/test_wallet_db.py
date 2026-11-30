from __future__ import annotations

from rika_pipeline.wallets.db import WalletDatabase, normalize_address


def test_wallet_database_is_resumable_and_deduplicates(tmp_path) -> None:
    path = tmp_path / "wallets.sqlite3"
    wallet = "0x" + "aB" * 20
    with WalletDatabase(path) as database:
        database.add_wallets([wallet], source="first", block_number=20)
        database.add_wallets(
            [wallet.lower()], source="second", block_number=30
        )
        database.set_checkpoint("next", 31)
        row = database.connection.execute(
            "SELECT * FROM wallets"
        ).fetchone()
        assert row["address"] == normalize_address(wallet)
        assert row["first_seen_block"] == 20
        assert row["last_seen_block"] == 30
        assert row["sources"] == "first,second"
    with WalletDatabase(path) as reopened:
        assert reopened.checkpoint("next") == "31"
        assert reopened.stats()["wallets"] == 1


def test_candidates_are_not_usable_relationships(tmp_path) -> None:
    with WalletDatabase(tmp_path / "wallets.sqlite3") as database:
        database.import_relationships(
            [
                {
                    "relation_id": "candidate-1",
                    "kind": "subset",
                    "status": "candidate",
                    "payload": {
                        "antecedent": {
                            "yes_token_id": "1",
                            "no_token_id": "2",
                        },
                        "consequent": {
                            "yes_token_id": "3",
                            "no_token_id": "4",
                        },
                    },
                }
            ],
            source="test",
        )
        assert database.relationships(
            ("certified", "platform_declared")
        ) == []
