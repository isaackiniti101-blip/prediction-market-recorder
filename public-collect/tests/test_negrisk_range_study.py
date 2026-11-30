"""Unit tests for NegRisk contiguous range-strip reconstruction."""

from __future__ import annotations

import importlib.util
import unittest
from decimal import Decimal
from pathlib import Path


def _load():
    import sys

    path = Path(__file__).resolve().parents[1] / "scripts" / "negrisk_range_study.py"
    spec = importlib.util.spec_from_file_location("negrisk_range_study", path)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


class RangeStudyTests(unittest.TestCase):
    def test_maximal_ranges(self) -> None:
        mod = _load()
        sizes = [Decimal(10), Decimal(8), Decimal(0), Decimal(5), Decimal(5), Decimal(5)]
        got = mod.maximal_ranges(sizes, min_q=Decimal("1"), min_legs=2)
        self.assertEqual(got, [(0, 1, Decimal(8)), (3, 5, Decimal(5))])

    def test_classify_axis(self) -> None:
        mod = _load()
        self.assertEqual(
            mod.classify_axis(
                [
                    "Will X get less than 5 years?",
                    "Will X get between 5 and 10 years?",
                    "Will X get between 10 and 20 years?",
                    "Will X get more than 20 years?",
                ]
            ),
            "threshold",
        )
        self.assertEqual(
            mod.classify_axis(
                [
                    "Will Alice win?",
                    "Will Bob win?",
                    "Will Carol win?",
                    "Will Dave win?",
                ]
            ),
            "unordered",
        )
        self.assertEqual(
            mod.classify_axis(
                [
                    "Will Elon Musk be richest person on December 31?",
                    "Will Larry Ellison be richest person on December 31?",
                    "Will Mark Zuckerberg be richest person on December 31?",
                    "Will Jeff Bezos be richest person on December 31?",
                    "Will Bernard Arnault be richest person on December 31?",
                    "Will Jensen Huang be richest person on December 31?",
                ]
            ),
            "unordered",
        )
        months = [
            f"Will {m} be Bitcoin's best month in 2026?"
            for m in (
                "January",
                "February",
                "March",
                "April",
                "May",
                "June",
                "July",
                "August",
                "September",
                "October",
                "November",
                "December",
            )
        ]
        self.assertEqual(mod.classify_axis(months), "month")

    def test_partial_range_then_break(self) -> None:
        mod = _load()
        tmod = mod._load_temporal()
        a1, a2, a3, a4 = "1", "2", "3", "4"
        events = {
            "evt": tmod.EventSpec(
                slug="evt",
                title="Evt",
                yes_assets=(a1, a2, a3, a4),
                end_date="2026-12-31T00:00:00Z",
            )
        }
        asset_to_events = {a: ["evt"] for a in (a1, a2, a3, a4)}
        titles = (
            "less than 5",
            "between 5 and 10",
            "between 10 and 20",
            "more than 20",
        )
        axis = {"evt": "threshold"}
        titles_by = {"evt": titles}
        activity = [
            {"type": "TRADE", "side": "BUY", "asset": a1, "size": 20, "timestamp": 1000},
            {"type": "TRADE", "side": "BUY", "asset": a2, "size": 15, "timestamp": 1100},
            # range [0,1] forms at 1100 with q=15
            {"type": "TRADE", "side": "BUY", "asset": a3, "size": 10, "timestamp": 1200},
            # expands to [0,2], closes prior [0,1]
            {"type": "TRADE", "side": "SELL", "asset": a2, "size": 15, "timestamp": 1200 + 86400},
            # breaks middle -> may leave [0,0] invalid (<2 legs) and [2,2] invalid
        ]
        eps = mod.reconstruct_range_episodes(
            "0xabc",
            activity,
            events=events,
            asset_to_events=asset_to_events,
            axis_by_slug=axis,
            titles_by_slug=titles_by,
            min_q=Decimal("1"),
            min_legs=2,
        )
        self.assertGreaterEqual(len(eps), 1)
        first = eps[0]
        self.assertEqual(first.start_idx, 0)
        self.assertEqual(first.end_idx, 1)
        self.assertEqual(Decimal(first.form_q), Decimal("15"))
        self.assertFalse(first.is_full_bag)
        self.assertEqual(first.axis_kind, "threshold")
        # After expand, a second episode [0,2] should exist and then close on sell
        wide = [e for e in eps if e.start_idx == 0 and e.end_idx == 2]
        self.assertEqual(len(wide), 1)
        self.assertEqual(Decimal(wide[0].form_q), Decimal("10"))
        self.assertEqual(wide[0].end_reason, "sell")


if __name__ == "__main__":
    unittest.main()
