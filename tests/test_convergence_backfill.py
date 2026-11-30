from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from rika_pipeline.convergence_backfill import (
    KALSHI_URL,
    POLYMARKET_URL,
    backfill,
    backfill_polymarket_recent,
    build_aligned_window,
    normalize_kalshi_market,
    normalize_polymarket_market,
    rebuild_from_raw,
)


class StubClient:
    def __init__(self, pages: list[dict[str, Any]]) -> None:
        self.pages = list(pages)
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def get(self, url: str, params: dict[str, Any]) -> dict[str, Any]:
        self.calls.append((url, dict(params)))
        return self.pages.pop(0)


def kalshi_market(ticker: str, result: str = "yes") -> dict[str, Any]:
    return {
        "ticker": ticker,
        "event_ticker": f"EVENT-{ticker}",
        "market_type": "binary",
        "title": f"Will {ticker} happen?",
        "subtitle": "A fixture",
        "rules_primary": f"Resolves Yes if {ticker} happens.",
        "rules_secondary": "Void if the event is cancelled.",
        "close_time": "2026-01-01T00:00:00Z",
        "settlement_ts": "2026-01-02T00:00:00Z",
        "settlement_value_dollars": "1.0000" if result == "yes" else "0.0000",
        "result": result,
        "status": "finalized",
    }


def polymarket_market(condition: str, prices: str = '["1", "0"]') -> dict[str, Any]:
    return {
        "conditionId": condition,
        "id": f"id-{condition}",
        "question": f"Will {condition} happen?",
        "description": f"Resolves Yes if {condition} happens.",
        "outcomes": '["Yes", "No"]',
        "outcomePrices": prices,
        "closed": True,
        "closedTime": "2026-01-02T00:00:00Z",
        "endDate": "2026-01-01T00:00:00Z",
        "slug": condition,
    }


def test_normalize_kalshi_keeps_rules_and_explicit_result() -> None:
    record, status = normalize_kalshi_market(kalshi_market("TEST", "no"))
    assert status == "accepted"
    assert record is not None
    assert record["resolution"] == "no"
    assert "Secondary rules" in record["rules"]
    assert record["metadata"]["status"] == "finalized"


def test_normalize_polymarket_maps_terminal_prices_voids_and_custom_sides() -> None:
    event = {"id": "event", "slug": "event", "resolutionSource": "authority"}
    yes, status = normalize_polymarket_market(polymarket_market("yes"), event)
    assert status == "accepted"
    assert yes is not None and yes["resolution"] == "yes"
    void, _ = normalize_polymarket_market(
        polymarket_market("void", '["0.5", "0.5"]'), event
    )
    assert void is not None and void["resolution"] == "void"
    custom = polymarket_market("custom")
    custom["outcomes"] = '["Up", "Down"]'
    custom_record, custom_status = normalize_polymarket_market(custom, event)
    assert custom_status == "accepted"
    assert custom_record is not None
    assert custom_record["metadata"]["canonical_yes_label"] == "Up"
    assert custom_record["metadata"]["canonical_no_label"] == "Down"
    assert "Canonical YES: Up" in custom_record["title"]
    invalid = polymarket_market("invalid")
    invalid["outcomes"] = '["Only one"]'
    assert normalize_polymarket_market(invalid, event) == (
        None,
        "non_binary_or_invalid_outcomes",
    )


def test_kalshi_backfill_resumes_and_preserves_raw_pages(tmp_path: Path) -> None:
    first = StubClient([{"markets": [kalshi_market("A")], "cursor": "next"}])
    partial = backfill("kalshi", tmp_path, max_pages=1, client=first)
    assert partial["complete"] is False
    assert first.calls == [(KALSHI_URL, {"limit": 1000, "mve_filter": "exclude"})]

    second = StubClient([{"markets": [kalshi_market("B", "no")], "cursor": ""}])
    complete = backfill("kalshi", tmp_path, max_pages=2, client=second)
    assert complete["complete"] is True
    assert complete["contracts"] == 2
    assert second.calls[0][1]["cursor"] == "next"
    rows = [json.loads(line) for line in (tmp_path / "kalshi-contracts.jsonl").read_text().splitlines()]
    assert {row["contract_id"] for row in rows} == {"A", "B"}
    assert all(row["metadata"]["raw_page_sha256"] for row in rows)
    assert len((tmp_path / "kalshi-raw-pages.jsonl").read_text().splitlines()) == 2

    unused = StubClient([])
    assert backfill("kalshi", tmp_path, client=unused)["contracts"] == 2
    assert unused.calls == []


def test_polymarket_backfill_flattens_event_markets(tmp_path: Path) -> None:
    page = {
        "events": [
            {
                "id": "event",
                "slug": "event",
                "markets": [polymarket_market("one"), polymarket_market("two")],
            }
        ],
        "next_cursor": None,
    }
    client = StubClient([page])
    manifest = backfill("polymarket", tmp_path, client=client)
    assert manifest["contracts"] == 2
    assert manifest["complete"] is True
    assert client.calls == [(POLYMARKET_URL, {"closed": "true", "limit": 500})]
    rebuilt = rebuild_from_raw("polymarket", tmp_path)
    assert rebuilt["schema_version"] == 2
    assert rebuilt["contracts"] == 2
    assert (tmp_path / "polymarket-contracts-v2.jsonl").exists()


def test_recent_keyset_rejects_cursor_cycle(tmp_path: Path) -> None:
    page = {
        "events": [{"closedTime": "2026-01-15T00:00:00Z", "markets": []}],
        "next_cursor": "same",
    }
    client = StubClient([page, page])
    with pytest.raises(RuntimeError, match="repeated its cursor"):
        backfill_polymarket_recent(
            tmp_path,
            start_time="2026-01-01T00:00:00Z",
            end_time="2026-02-01T00:00:00Z",
            max_pages=2,
            client=client,
        )
    assert client.calls[0] == (
        POLYMARKET_URL,
        {
            "closed": "true",
            "limit": 500,
            "order": "closedTime",
            "ascending": "false",
        },
    )


def test_build_aligned_window_filters_both_venues_by_terminal_time(tmp_path: Path) -> None:
    included = {
        "venue": "kalshi",
        "contract_id": "in",
        "resolved_time": "2026-01-15T00:00:00Z",
        "resolution": "yes",
    }
    outside = {
        "venue": "kalshi",
        "contract_id": "out",
        "resolved_time": "2025-12-31T00:00:00Z",
        "resolution": "no",
    }
    (tmp_path / "kalshi-contracts.jsonl").write_text(
        json.dumps(included) + "\n" + json.dumps(outside) + "\n", encoding="utf-8"
    )
    included["venue"] = "polymarket"
    outside["venue"] = "polymarket"
    (tmp_path / "polymarket-overlap-contracts.jsonl").write_text(
        json.dumps(included) + "\n" + json.dumps(outside) + "\n", encoding="utf-8"
    )
    manifest = build_aligned_window(
        tmp_path,
        start_time="2026-01-01T00:00:00Z",
        end_time="2026-02-01T00:00:00Z",
    )
    assert manifest["venues"]["kalshi"]["counts"] == {
        "included": 1,
        "outside_window": 1,
    }
    assert manifest["venues"]["polymarket"]["counts"]["included"] == 1


def test_build_aligned_window_uses_intersection_of_observed_ranges(tmp_path: Path) -> None:
    def write_contracts(path: Path, venue: str, times: list[str]) -> None:
        path.write_text(
            "".join(
                json.dumps(
                    {
                        "venue": venue,
                        "contract_id": str(index),
                        "resolved_time": terminal,
                        "resolution": "yes",
                    }
                )
                + "\n"
                for index, terminal in enumerate(times)
            ),
            encoding="utf-8",
        )

    write_contracts(
        tmp_path / "kalshi-contracts.jsonl",
        "kalshi",
        ["2026-01-02T00:00:00Z", "2026-01-03T00:00:00Z"],
    )
    write_contracts(
        tmp_path / "polymarket-overlap-contracts.jsonl",
        "polymarket",
        ["2026-01-01T00:00:00Z", "2026-01-02T12:00:00Z"],
    )

    manifest = build_aligned_window(
        tmp_path,
        start_time="2026-01-01T00:00:00Z",
        end_time="2026-01-04T00:00:00Z",
    )

    assert manifest["schema_version"] == 2
    assert manifest["window"] == {
        "start": "2026-01-02T00:00:00+00:00",
        "end": "2026-01-02T12:00:00+00:00",
    }
    assert manifest["venues"]["kalshi"]["counts"]["included"] == 1
    assert manifest["venues"]["polymarket"]["counts"]["included"] == 1
