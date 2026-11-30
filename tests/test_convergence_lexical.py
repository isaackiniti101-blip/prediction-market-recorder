from __future__ import annotations

import json
from pathlib import Path

from rika_pipeline.convergence import ConvergenceDatabase
from rika_pipeline.convergence_lexical import generate_lexical_candidates


def test_lexical_candidates_are_cross_venue_and_date_blocked(tmp_path: Path) -> None:
    rows = [
        {
            "venue": "kalshi",
            "contract_id": "k1",
            "title": "Nationals win by over 4.5 runs?",
            "rules": "Washington Nationals beats Atlanta by more than 4.5 runs",
            "close_time": "2026-05-23T23:20:00Z",
            "resolution": "no",
        },
        {
            "venue": "polymarket",
            "contract_id": "p1",
            "title": "Nationals vs Braves: Washington -4.5",
            "rules": "Washington Nationals must beat Atlanta Braves by over 4.5 runs",
            "close_time": "2026-05-23T23:10:00Z",
            "resolution": "no",
        },
        {
            "venue": "polymarket",
            "contract_id": "p2",
            "title": "Nationals vs Braves: Washington -4.5",
            "rules": "Washington Nationals must beat Atlanta Braves by over 4.5 runs",
            "close_time": "2025-05-23T23:10:00Z",
            "resolution": "yes",
        },
    ]
    source = tmp_path / "contracts.jsonl"
    source.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
    with ConvergenceDatabase(tmp_path / "study.sqlite3") as database:
        database.init()
        database.ingest_jsonl(source)
        result = generate_lexical_candidates(
            database,
            top_k=2,
            minimum_shared_features=2,
            minimum_similarity=0.1,
        )
        pairs = list(database.connection.execute("SELECT * FROM convergence_candidates"))
    assert result["candidate_pairs"] == 1
    assert (pairs[0]["left_key"], pairs[0]["right_key"]) == (
        "kalshi:k1",
        "polymarket:p1",
    )
