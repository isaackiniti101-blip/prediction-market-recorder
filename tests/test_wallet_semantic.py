from __future__ import annotations

from decimal import Decimal

from rika_pipeline.wallets.db import WalletDatabase
from rika_pipeline.wallets.matcher import match_all
from rika_pipeline.wallets.semantic import SemanticGraph

WALLET = "0x" + "ab" * 20


def _market(
    condition: str,
    threshold: str,
    yes_token: str,
    no_token: str,
) -> dict[str, object]:
    return {
        "conditionId": condition,
        "questionID": f"question-{condition}",
        "question": f"Will Bitcoin reach ${threshold} in July?",
        "description": (
            "Resolves Yes if a Binance BTC/USDT one-minute candle reaches "
            f"${threshold} from July 1 through July 31. Resolution source: "
            "https://example.test/binance"
        ),
        "slug": f"bitcoin-{threshold}",
        "endDate": "2026-08-01T04:00:00Z",
        "outcomes": '["Yes", "No"]',
        "clobTokenIds": f'["{yes_token}", "{no_token}"]',
        "negRisk": False,
        "groupItemTitle": f"↑ {threshold}",
        "events": [
            {
                "id": "bitcoin-july",
                "title": "What price will Bitcoin hit in July?",
                "description": "Bitcoin price thresholds in July",
                "slug": "bitcoin-july",
            }
        ],
    }


def test_graph_generates_reviewable_threshold_subset_and_syncs(tmp_path) -> None:
    with WalletDatabase(tmp_path / "wallets.sqlite3") as database:
        graph = SemanticGraph(database)
        graph.ingest_market(_market("low", "67,500", "low-yes", "low-no"))
        graph.ingest_market(_market("high", "70,000", "high-yes", "high-no"))
        result = graph.generate_candidates(minimum_similarity=0)
        assert result.markets == 2
        assert result.subset_candidates == 1
        packet = graph.review_packet()
        assert len(packet) == 1
        assert packet[0]["antecedent"]["source_hash"]
        assert packet[0]["consequent"]["contract"]["condition_id"] == "low"

        candidate = database.connection.execute(
            """SELECT * FROM semantic_candidates
               WHERE kind='subset'"""
        ).fetchone()
        assert candidate["status"] == "candidate"
        assert database.relationships(("certified",)) == []

        database.add_wallets([WALLET], source="test")
        database.replace_positions(
            WALLET,
            [
                {
                    "asset": "high-no",
                    "conditionId": "high",
                    "outcome": "No",
                    "size": "12000",
                    "avgPrice": "0.4",
                },
                {
                    "asset": "low-yes",
                    "conditionId": "low",
                    "outcome": "Yes",
                    "size": "13000",
                    "avgPrice": "0.5",
                },
            ],
        )
        hits = graph.candidate_wallet_hits(
            minimum_floor=Decimal("10000")
        )
        assert len(hits) == 1
        assert hits[0]["status"] == "candidate_not_guaranteed"
        assert hits[0]["floor_value"] == "12000"

        graph.apply_reviews(
            [
                {
                    "candidate_id": candidate["candidate_id"],
                    "verdict": "certified",
                    "reviewed_by": "reviewer-key",
                    "attestation": "rules and windows independently checked",
                }
            ],
            source="test",
        )
        assert graph.sync_certified_relationships() > 0
        assert match_all(database, minimum_floor=Decimal("10000")) == 1
        match = database.connection.execute(
            "SELECT * FROM basket_matches"
        ).fetchone()
        assert match["kind"] == "subset"
        assert match["floor_value"] == "12000"


def test_semantic_change_deactivates_old_certification(tmp_path) -> None:
    with WalletDatabase(tmp_path / "wallets.sqlite3") as database:
        graph = SemanticGraph(database)
        graph.ingest_market(_market("low", "67,500", "low-yes", "low-no"))
        graph.ingest_market(_market("high", "70,000", "high-yes", "high-no"))
        graph.generate_candidates(minimum_similarity=0)
        candidate = database.connection.execute(
            """SELECT candidate_id FROM semantic_candidates
               WHERE kind='subset'"""
        ).fetchone()
        graph.apply_reviews(
            [
                {
                    "candidate_id": candidate["candidate_id"],
                    "verdict": "certified",
                    "reviewed_by": "reviewer-key",
                    "attestation": "checked",
                }
            ],
            source="test",
        )
        assert graph.sync_certified_relationships() > 0
        assert database.relationships(("certified",))
        changed = _market("high", "70,000", "high-yes", "high-no")
        changed["description"] = "Materially amended resolution rules"
        graph.ingest_market(changed)
        assert graph.sync_certified_relationships() == 0
        assert database.relationships(("certified",)) == []


def test_held_condition_ids_are_limited_to_qualifying_wallets(tmp_path) -> None:
    with WalletDatabase(tmp_path / "wallets.sqlite3") as database:
        database.add_wallets([WALLET], source="test")
        database.save_screening(
            WALLET, value="15000", status="ok"
        )
        database.replace_positions(
            WALLET,
            [
                {
                    "asset": "yes",
                    "conditionId": "condition",
                    "outcome": "Yes",
                    "size": "1",
                },
                {
                    "asset": "resolved",
                    "conditionId": "resolved-condition",
                    "outcome": "Yes",
                    "size": "1",
                    "redeemable": True,
                },
            ],
        )
        database.connection.commit()
        assert SemanticGraph(database).held_condition_ids() == ["condition"]


def test_binary_custom_outcome_labels_are_mapped_by_index(tmp_path) -> None:
    payload = _market("custom", "70,000", "up-token", "down-token")
    payload["outcomes"] = '["Up", "Down"]'
    with WalletDatabase(tmp_path / "wallets.sqlite3") as database:
        graph = SemanticGraph(database)
        graph.ingest_market(payload)
        version = database.connection.execute(
            "SELECT semantic_json FROM semantic_market_versions"
        ).fetchone()
        assert '"yes_label":"Up"' in version["semantic_json"]
        yes = database.connection.execute(
            """SELECT token_id FROM semantic_event_nodes
               WHERE side='YES'"""
        ).fetchone()
        assert yes["token_id"] == "up-token"


def test_negative_risk_group_does_not_propose_subset(tmp_path) -> None:
    first = _market("score-a", "1", "a-yes", "a-no")
    second = _market("score-b", "2", "b-yes", "b-no")
    first["negRisk"] = True
    second["negRisk"] = True
    first["groupItemTitle"] = "Score A"
    second["groupItemTitle"] = "Score B"
    first["question"] = "Will the exact score be A?"
    second["question"] = "Will the exact score be B?"
    with WalletDatabase(tmp_path / "wallets.sqlite3") as database:
        graph = SemanticGraph(database)
        graph.ingest_market(first)
        graph.ingest_market(second)
        result = graph.generate_candidates(minimum_similarity=1.1)
        assert result.related_candidates == 0
        assert result.subset_candidates == 0


def test_certified_subset_sync_derives_transitive_relationship(tmp_path) -> None:
    with WalletDatabase(tmp_path / "wallets.sqlite3") as database:
        graph = SemanticGraph(database)
        for name in ("a", "b", "c"):
            payload = _market(
                name, str(10 + ord(name)), f"{name}-yes", f"{name}-no"
            )
            payload["events"] = [
                {
                    "id": f"event-{name}",
                    "title": f"Event {name}",
                    "slug": f"event-{name}",
                }
            ]
            graph.ingest_market(payload)
        markets = {
            row["condition_id"]: row for row in graph.active_markets()
        }
        for left, right in (("a", "b"), ("b", "c")):
            graph._upsert_candidate(  # noqa: SLF001 - graph proof fixture
                kind="subset",
                antecedent_node_id=markets[left]["yes_node_id"],
                consequent_node_id=markets[right]["yes_node_id"],
                score=1,
                generator="test",
                evidence={"test": True},
            )
        database.connection.commit()
        candidates = database.connection.execute(
            "SELECT candidate_id FROM semantic_candidates ORDER BY candidate_id"
        ).fetchall()
        graph.apply_reviews(
            [
                {
                    "candidate_id": row["candidate_id"],
                    "verdict": "certified",
                    "reviewed_by": "reviewer-key",
                    "attestation": "checked",
                }
                for row in candidates
            ],
            source="test",
        )
        assert graph.sync_certified_relationships() == 3
        payloads = [
            row["payload_json"]
            for row in database.relationships(("certified",))
        ]
        assert sum('"derived":true' in payload for payload in payloads) == 1
