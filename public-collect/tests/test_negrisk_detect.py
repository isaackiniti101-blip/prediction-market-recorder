"""Unit tests for NegRisk all-YES bag detection (no network)."""

from __future__ import annotations

import json
import unittest
from decimal import Decimal

from public_collect.negrisk_detect import (
    NegRiskEventSpec,
    classify_exit_from_activity,
    days_until,
    detect_yes_bags,
    event_spec_from_gamma,
)


def _gamma_event() -> dict:
    return {
        "slug": "demo-negrisk",
        "title": "Demo NegRisk Event",
        "negRisk": True,
        "markets": [
            {
                "conditionId": "c1",
                "question": "A?",
                "outcomes": json.dumps(["Yes", "No"]),
                "clobTokenIds": json.dumps(["ya", "na"]),
            },
            {
                "conditionId": "c2",
                "question": "B?",
                "outcomes": json.dumps(["Yes", "No"]),
                "clobTokenIds": json.dumps(["yb", "nb"]),
            },
            {
                "conditionId": "c3",
                "question": "C?",
                "outcomes": json.dumps(["Yes", "No"]),
                "clobTokenIds": json.dumps(["yc", "nc"]),
            },
        ],
    }


class DetectTests(unittest.TestCase):
    def test_event_spec_requires_negrisk_and_three_yes_legs(self) -> None:
        spec = event_spec_from_gamma(_gamma_event())
        assert spec is not None
        self.assertEqual(spec.n_outcomes, 3)
        self.assertEqual(spec.yes_assets, ("ya", "yb", "yc"))
        incomplete = _gamma_event()
        incomplete["markets"] = incomplete["markets"][:2]
        self.assertIsNone(event_spec_from_gamma(incomplete))
        no_flag = _gamma_event()
        no_flag["negRisk"] = False
        self.assertIsNone(event_spec_from_gamma(no_flag))

    def test_detects_complete_yes_bag_and_edge(self) -> None:
        spec = event_spec_from_gamma(_gamma_event())
        assert spec is not None
        positions = [
            {
                "asset": "ya",
                "outcome": "Yes",
                "outcomeIndex": 0,
                "negativeRisk": True,
                "size": 100,
                "avgPrice": 0.20,
                "currentValue": 25,
                "conditionId": "c1",
                "title": "A?",
            },
            {
                "asset": "yb",
                "outcome": "Yes",
                "outcomeIndex": 0,
                "negativeRisk": True,
                "size": 80,
                "avgPrice": 0.25,
                "currentValue": 30,
                "conditionId": "c2",
                "title": "B?",
            },
            {
                "asset": "yc",
                "outcome": "Yes",
                "outcomeIndex": 0,
                "negativeRisk": True,
                "size": 120,
                "avgPrice": 0.30,
                "currentValue": 40,
                "conditionId": "c3",
                "title": "C?",
            },
            {
                "asset": "na",
                "outcome": "No",
                "outcomeIndex": 1,
                "negativeRisk": True,
                "size": 999,
                "avgPrice": 0.5,
                "currentValue": 500,
            },
        ]
        bags = detect_yes_bags(
            "0xabc", positions, [spec], minimum_q=Decimal("10")
        )
        self.assertEqual(len(bags), 1)
        bag = bags[0]
        self.assertEqual(bag.matched_q, Decimal("80"))
        # cost = 80*(0.20+0.25+0.30) = 60; floor = 80; edge = 20
        self.assertEqual(bag.cost, Decimal("60.00"))
        self.assertEqual(bag.floor, Decimal("80"))
        self.assertEqual(bag.edge, Decimal("20.00"))

    def test_missing_leg_yields_no_bag(self) -> None:
        spec = NegRiskEventSpec(
            event_slug="x",
            event_title="x",
            yes_assets=("ya", "yb", "yc"),
            condition_ids=("c1", "c2", "c3"),
            market_titles=("A", "B", "C"),
        )
        positions = [
            {
                "asset": "ya",
                "outcome": "Yes",
                "size": 50,
                "avgPrice": 0.1,
                "currentValue": 5,
            },
            {
                "asset": "yb",
                "outcome": "Yes",
                "size": 50,
                "avgPrice": 0.1,
                "currentValue": 5,
            },
        ]
        self.assertEqual(detect_yes_bags("0xabc", positions, [spec]), [])

    def test_days_until_parses_iso(self) -> None:
        from datetime import datetime, timezone

        now = datetime(2026, 7, 1, tzinfo=timezone.utc)
        self.assertAlmostEqual(
            days_until("2026-07-11T00:00:00Z", now=now) or -1,
            10.0,
            places=5,
        )

    def test_exit_classification(self) -> None:
        assets = ["ya", "yb", "yc"]
        self.assertEqual(classify_exit_from_activity([], yes_assets=assets), "unknown")
        self.assertEqual(
            classify_exit_from_activity(
                [{"type": "TRADE", "side": "BUY", "asset": "ya"}],
                yes_assets=assets,
            ),
            "open",
        )
        self.assertEqual(
            classify_exit_from_activity(
                [{"type": "TRADE", "side": "SELL", "asset": "yb"}],
                yes_assets=assets,
            ),
            "sold",
        )
        self.assertEqual(
            classify_exit_from_activity(
                [{"type": "REDEEM", "asset": "yc"}],
                yes_assets=assets,
            ),
            "redeemed",
        )


if __name__ == "__main__":
    unittest.main()
