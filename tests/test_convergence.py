from __future__ import annotations

import json
from pathlib import Path

import pytest

from rika_pipeline.convergence import (
    Contract,
    ConvergenceDatabase,
    calculate_metrics,
    generate_candidates,
    metrics_document,
    wilson_interval,
)


def _write_jsonl(path: Path, rows: list[dict[str, object]]) -> None:
    path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")


def _contract(venue: str, contract_id: str, resolution: str, event: str) -> dict[str, object]:
    return {
        "venue": venue,
        "contract_id": contract_id,
        "title": f"Will event {event} happen?",
        "description": f"Contract for event {event}",
        "rules": f"Resolves Yes exactly when event {event} happens before 2030 UTC.",
        "close_time": "2030-01-01T00:00:00Z",
        "resolution_source": "https://example.test/source",
        "resolution": resolution,
        "source_url": f"https://example.test/{venue}/{contract_id}",
    }


def test_contract_rejects_missing_or_nonbinary_resolution() -> None:
    with pytest.raises(ValueError, match="missing required"):
        Contract.from_mapping({"venue": "one"})
    row = _contract("one", "1", "yes", "a")
    row["resolution"] = "maybe"
    with pytest.raises(ValueError, match="resolution must be"):
        Contract.from_mapping(row)


def test_ingest_is_idempotent_and_rejects_conflicting_duplicate(tmp_path: Path) -> None:
    source = tmp_path / "contracts.jsonl"
    row = _contract("one", "1", "yes", "a")
    _write_jsonl(source, [row])
    with ConvergenceDatabase(tmp_path / "study.sqlite3") as database:
        database.init()
        assert database.ingest_jsonl(source) == (1, 0)
        assert database.ingest_jsonl(source) == (0, 1)
        row["rules"] = "materially different rules"
        _write_jsonl(source, [row])
        with pytest.raises(ValueError, match="conflicting duplicate"):
            database.ingest_jsonl(source)


def test_candidate_retrieval_is_cross_venue_and_resumable(tmp_path: Path) -> None:
    source = tmp_path / "contracts.jsonl"
    rows = [
        _contract("one", "a", "yes", "alpha"),
        _contract("one", "b", "no", "alpha-neighbor"),
        _contract("two", "c", "yes", "alpha-match"),
        _contract("two", "d", "no", "unrelated"),
    ]
    _write_jsonl(source, rows)
    with ConvergenceDatabase(tmp_path / "study.sqlite3") as database:
        database.init()
        database.ingest_jsonl(source)
        vectors = {
            "one:a": (1.0, 0.0),
            "one:b": (0.999, 0.001),
            "two:c": (0.998, 0.002),
            "two:d": (0.0, 1.0),
        }
        for row in database.contracts():
            database.store_embedding(row["text_hash"], "test", 2, vectors[row["contract_key"]])
        database.connection.commit()
        assert generate_candidates(
            database,
            model="test",
            dimensions=2,
            top_k=1,
            minimum_similarity=0.99,
            allow_bruteforce=True,
        ) == 2
        pairs = {
            (row["left_key"], row["right_key"])
            for row in database.connection.execute("SELECT * FROM convergence_candidates")
        }
        assert pairs == {("one:a", "two:c"), ("one:b", "two:c")}
        exported = tmp_path / "blind.jsonl"
        assert database.export_blind_candidates(exported) == 2
        exported_rows = [json.loads(line) for line in exported.read_text().splitlines()]
        assert all("resolution" not in row for row in exported_rows)
        assert [row["similarity"] for row in exported_rows] == sorted(
            (row["similarity"] for row in exported_rows), reverse=True
        )
        database.connection.execute(
            """INSERT INTO convergence_candidates(
                   left_key, right_key, embedding_model, dimensions, similarity
               ) VALUES (?, ?, ?, ?, ?)""",
            ("one:a", "two:d", "test", 2, 1.0),
        )
        database.connection.commit()
        diverse = tmp_path / "blind-diverse.jsonl"
        assert database.export_blind_candidates(
            diverse, limit=2, diverse_left=True
        ) == 2
        diverse_rows = [json.loads(line) for line in diverse.read_text().splitlines()]
        assert len({row["left_key"] for row in diverse_rows}) == 2
        verdicts = tmp_path / "verdicts.jsonl"
        _write_jsonl(
            verdicts,
            [
                {
                    "left_key": "one:a",
                    "right_key": "two:c",
                    "verdict": "equivalent",
                    "confidence": 0.99,
                    "reason": "same fixture event",
                }
            ],
        )
        assert database.import_verdicts_jsonl(verdicts, model="human:test") == 1


def test_metrics_include_pairs_triples_inverse_and_exclusions(tmp_path: Path) -> None:
    source = tmp_path / "contracts.jsonl"
    rows = [
        _contract("a", "1", "yes", "one"),
        _contract("b", "1", "yes", "one"),
        _contract("c", "1", "no", "not-one"),
        _contract("a", "2", "yes", "two"),
        _contract("b", "2", "no", "two"),
        _contract("a", "3", "void", "three"),
        _contract("b", "3", "yes", "three"),
    ]
    _write_jsonl(source, rows)
    with ConvergenceDatabase(tmp_path / "study.sqlite3") as database:
        database.init()
        database.ingest_jsonl(source)
        edges = [
            ("a:1", "b:1", "equivalent"),
            ("a:1", "c:1", "inverse"),
            ("b:1", "c:1", "inverse"),
            ("a:2", "b:2", "equivalent"),
            ("a:3", "b:3", "equivalent"),
        ]
        database.replace_candidates((left, right, "test-embedding", 2, 0.99) for left, right, _ in edges)
        for left, right, verdict in edges:
            database.store_verdict(
                left,
                right,
                verdict,
                0.95,
                "fixture",
                "test-verifier",
                {"fixture": True},
            )
        metrics, diagnostics = calculate_metrics(
            database, verifier_model="test-verifier", minimum_confidence=0.9
        )
    by_venues = {metric.venues: metric for metric in metrics}
    ab = by_venues[("a", "b")]
    assert (ab.comparable, ab.converged, ab.diverged, ab.excluded) == (2, 1, 1, 1)
    assert by_venues[("a", "c")].converged == 1
    assert by_venues[("b", "c")].converged == 1
    abc = by_venues[("a", "b", "c")]
    assert (abc.comparable, abc.converged, abc.diverged) == (1, 1, 0)
    assert diagnostics["verified_edges"] == 5
    document = metrics_document(metrics, diagnostics)
    assert document["unit"].startswith("verified equivalent event group")


def test_triple_requires_a_complete_verified_clique(tmp_path: Path) -> None:
    source = tmp_path / "contracts.jsonl"
    _write_jsonl(
        source,
        [
            _contract("a", "1", "yes", "one"),
            _contract("b", "1", "yes", "one"),
            _contract("c", "1", "yes", "one"),
        ],
    )
    with ConvergenceDatabase(tmp_path / "study.sqlite3") as database:
        database.init()
        database.ingest_jsonl(source)
        database.replace_candidates(
            [
                ("a:1", "b:1", "embedding", 2, 0.99),
                ("b:1", "c:1", "embedding", 2, 0.99),
            ]
        )
        for left, right in (("a:1", "b:1"), ("b:1", "c:1")):
            database.store_verdict(
                left, right, "equivalent", 0.99, "fixture", "verifier", {"fixture": True}
            )
        metrics, _ = calculate_metrics(database, verifier_model="verifier")
    by_venues = {metric.venues: metric for metric in metrics}
    assert by_venues[("a", "b", "c")].comparable == 0


def test_wilson_interval_quantifies_zero_divergence_precision() -> None:
    low_10k, high_10k = wilson_interval(10_000, 10_000)
    low_100k, high_100k = wilson_interval(100_000, 100_000)
    assert high_10k == pytest.approx(1.0)
    assert 1 - low_10k < 0.0004
    assert 1 - low_100k < 0.00004
