"""Tests for Tier A2 stackables reconstruction."""

from __future__ import annotations

import importlib.util
import sys
import unittest
from decimal import Decimal
from pathlib import Path


def _load():
    path = Path(__file__).resolve().parents[1] / "scripts" / "stackables_study.py"
    spec = importlib.util.spec_from_file_location("stackables_study", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    assert spec.loader
    spec.loader.exec_module(mod)
    return mod


def _load_bake():
    path = Path(__file__).resolve().parents[1] / "scripts" / "bake_stackables_b1.py"
    spec = importlib.util.spec_from_file_location("bake_stackables_b1", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    assert spec.loader
    spec.loader.exec_module(mod)
    return mod


def _load_bake_c2():
    path = Path(__file__).resolve().parents[1] / "scripts" / "bake_stackables_c2.py"
    spec = importlib.util.spec_from_file_location("bake_stackables_c2", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    assert spec.loader
    spec.loader.exec_module(mod)
    return mod


class StackablesTests(unittest.TestCase):
    def test_yes_low_no_high_forms_cover(self) -> None:
        mod = _load()
        yes_lo, no_hi = "yes50", "no60"
        g = mod.StackGroup(
            group_id="e|above:50000|no_above:60000",
            kind="A2",
            event_slug="e",
            event_title="E",
            end_date="2026-07-29T00:00:00Z",
            low_threshold=50000,
            high_threshold=60000,
            yes_low_asset=yes_lo,
            no_high_asset=no_hi,
        )
        groups = {g.group_id: g}
        asset_to = {yes_lo: [g.group_id], no_hi: [g.group_id]}
        activity = [
            {"type": "TRADE", "side": "BUY", "asset": yes_lo, "size": 20, "timestamp": 100},
            {"type": "TRADE", "side": "BUY", "asset": no_hi, "size": 15, "timestamp": 200},
            {"type": "TRADE", "side": "SELL", "asset": yes_lo, "size": 20, "timestamp": 200 + 86400},
        ]
        eps = mod.reconstruct_stack_episodes(
            "0x1",
            activity,
            groups=groups,
            asset_to_groups=asset_to,
            catalog_assets={yes_lo, no_hi},
            min_q=Decimal("1"),
        )
        self.assertEqual(len(eps), 1)
        self.assertEqual(eps[0].form_ts, 200)
        self.assertEqual(Decimal(eps[0].form_q), Decimal("15"))
        self.assertEqual(eps[0].end_reason, "sell")

    def test_a1_above_below_forms_cover(self) -> None:
        mod = _load()
        catalog = {
            "groups": [
                {
                    "group_id": "e1|above:50000|below:60000",
                    "kind": "A1_above_below",
                    "event_slug": "e1",
                    "event_title": "E1",
                    "end_date": "2026-07-29T00:00:00Z",
                    "low_threshold": 50000,
                    "high_threshold": 60000,
                    "legs": [
                        {"role": "yes_above_low", "asset": "yesAbove50", "threshold": 50000},
                        {"role": "yes_below_high", "asset": "yesBelow60", "threshold": 60000},
                    ],
                }
            ]
        }
        path = Path(self._write(catalog))
        groups, assets = mod.load_groups(path)
        self.assertEqual(len(groups), 1)
        self.assertEqual(assets, {"yesAbove50", "yesBelow60"})
        g = next(iter(groups.values()))
        self.assertEqual(g.kind, "A1_above_below")
        self.assertEqual(g.yes_low_asset, "yesAbove50")
        self.assertEqual(g.no_high_asset, "yesBelow60")
        asset_to = {a: [g.group_id] for a in assets}
        activity = [
            {"type": "TRADE", "side": "BUY", "asset": "yesAbove50", "size": 10, "timestamp": 100},
            {"type": "TRADE", "side": "BUY", "asset": "yesBelow60", "size": 7, "timestamp": 200},
            {"type": "REDEEM", "asset": "yesBelow60", "size": 7, "timestamp": 200 + 86400},
        ]
        eps = mod.reconstruct_stack_episodes(
            "0x2",
            activity,
            groups=groups,
            asset_to_groups=asset_to,
            catalog_assets=assets,
            min_q=Decimal("1"),
        )
        self.assertEqual(len(eps), 1)
        self.assertEqual(eps[0].form_ts, 200)
        self.assertEqual(Decimal(eps[0].form_q), Decimal("7"))
        self.assertEqual(eps[0].end_reason, "redeem")

    def test_a3_over_under_forms_cover(self) -> None:
        mod = _load()
        catalog = {
            "groups": [
                {
                    "group_id": "g1|over:40|under:48",
                    "kind": "A3_over_under",
                    "event_slug": "g1",
                    "event_title": "G1",
                    "end_date": None,
                    "low_threshold": 40,
                    "high_threshold": 48,
                    "legs": [
                        {"role": "yes_over_low", "asset": "yesOver40", "threshold": 40},
                        {"role": "yes_under_high", "asset": "yesUnder48", "threshold": 48},
                    ],
                }
            ]
        }
        path = Path(self._write(catalog))
        groups, assets = mod.load_groups(path)
        self.assertEqual(len(groups), 1)
        g = next(iter(groups.values()))
        self.assertEqual(g.kind, "A3_over_under")
        self.assertEqual(g.yes_low_asset, "yesOver40")
        self.assertEqual(g.no_high_asset, "yesUnder48")
        asset_to = {a: [g.group_id] for a in assets}
        activity = [
            {"type": "TRADE", "side": "BUY", "asset": "yesOver40", "size": 5, "timestamp": 10},
            {"type": "TRADE", "side": "BUY", "asset": "yesUnder48", "size": 9, "timestamp": 20},
        ]
        eps = mod.reconstruct_stack_episodes(
            "0x3",
            activity,
            groups=groups,
            asset_to_groups=asset_to,
            catalog_assets=assets,
            min_q=Decimal("1"),
        )
        self.assertEqual(len(eps), 1)
        self.assertEqual(eps[0].form_ts, 20)
        self.assertEqual(Decimal(eps[0].form_q), Decimal("5"))
        self.assertTrue(eps[0].censored)
        self.assertEqual(eps[0].end_reason, "still_open_at_history_end")

    def test_b1_by_yes_no_by_forms_cover(self) -> None:
        mod = _load()
        # yes_by_late = YES token of later deadline (by U); no_by_early = NO
        # token of earlier deadline (by L). Legs are ordered [late, early].
        catalog = {
            "groups": [
                {
                    "group_id": "megaeth-airdrop-by|no_by:2026-06-30|yes_by:2026-12-31",
                    "kind": "B1_by_yes_no_by",
                    "event_slug": "megaeth-airdrop-by",
                    "event_title": "MegaETH airdrop by...?",
                    "end_date": "2027-01-01T05:00:00Z",
                    "low_threshold": 739797.0,
                    "high_threshold": 739981.0,
                    "legs": [
                        {"role": "yes_by_late", "asset": "yesByDec31", "deadline": "2026-12-31"},
                        {"role": "no_by_early", "asset": "noByJun30", "deadline": "2026-06-30"},
                    ],
                }
            ]
        }
        path = Path(self._write(catalog))
        groups, assets = mod.load_groups(path)
        self.assertEqual(len(groups), 1)
        self.assertEqual(assets, {"yesByDec31", "noByJun30"})
        g = next(iter(groups.values()))
        self.assertEqual(g.kind, "B1_by_yes_no_by")
        # low bound (L) = earlier deadline NO leg; high bound (U) = later YES leg
        self.assertEqual(g.yes_low_asset, "noByJun30")
        self.assertEqual(g.no_high_asset, "yesByDec31")
        asset_to = {a: [g.group_id] for a in assets}
        activity = [
            {"type": "TRADE", "side": "BUY", "asset": "yesByDec31", "size": 12, "timestamp": 100},
            {"type": "TRADE", "side": "BUY", "asset": "noByJun30", "size": 8, "timestamp": 200},
            {"type": "TRADE", "side": "SELL", "asset": "noByJun30", "size": 8, "timestamp": 200 + 86400},
        ]
        eps = mod.reconstruct_stack_episodes(
            "0x4",
            activity,
            groups=groups,
            asset_to_groups=asset_to,
            catalog_assets=assets,
            min_q=Decimal("1"),
        )
        self.assertEqual(len(eps), 1)
        self.assertEqual(eps[0].form_ts, 200)
        self.assertEqual(Decimal(eps[0].form_q), Decimal("8"))
        self.assertEqual(eps[0].end_reason, "sell")

    def test_c2_double_chance_forms_cover(self) -> None:
        mod = _load()
        # legs are the NO tokens of the two win markets; overlap = draw.
        catalog = {
            "groups": [
                {
                    "group_id": "soccer-a-vs-b|dc",
                    "kind": "C2_double_chance",
                    "event_slug": "soccer-a-vs-b",
                    "event_title": "Soccer: A vs B",
                    "end_date": "2026-08-01T00:00:00Z",
                    "low_threshold": 0.0,
                    "high_threshold": 1.0,
                    "legs": [
                        {"role": "no_win_low", "asset": "noWinA"},
                        {"role": "no_win_high", "asset": "noWinB"},
                    ],
                }
            ]
        }
        path = Path(self._write(catalog))
        groups, assets = mod.load_groups(path)
        self.assertEqual(len(groups), 1)
        self.assertEqual(assets, {"noWinA", "noWinB"})
        g = next(iter(groups.values()))
        self.assertEqual(g.kind, "C2_double_chance")
        self.assertEqual(g.yes_low_asset, "noWinA")
        self.assertEqual(g.no_high_asset, "noWinB")
        asset_to = {a: [g.group_id] for a in assets}
        activity = [
            {"type": "TRADE", "side": "BUY", "asset": "noWinA", "size": 6, "timestamp": 10},
            {"type": "TRADE", "side": "BUY", "asset": "noWinB", "size": 4, "timestamp": 20},
            {"type": "TRADE", "side": "SELL", "asset": "noWinB", "size": 4, "timestamp": 20 + 86400},
        ]
        eps = mod.reconstruct_stack_episodes(
            "0x5",
            activity,
            groups=groups,
            asset_to_groups=asset_to,
            catalog_assets=assets,
            min_q=Decimal("1"),
        )
        self.assertEqual(len(eps), 1)
        self.assertEqual(eps[0].form_ts, 20)
        self.assertEqual(Decimal(eps[0].form_q), Decimal("4"))
        self.assertEqual(eps[0].end_reason, "sell")

    def test_c2_bake_groups_from_event(self) -> None:
        bake = _load_bake_c2()
        event = {
            "slug": "soccer-a-vs-b",
            "title": "Soccer: A vs. B",
            "endDate": "2026-08-01T00:00:00Z",
            "negRisk": True,
            "markets": [
                {
                    "question": "Will A beat B?",
                    "outcomes": '["Yes", "No"]',
                    "clobTokenIds": '["yesWinA", "noWinA"]',
                },
                {
                    "question": "Will A vs. B end in a draw?",
                    "outcomes": '["Yes", "No"]',
                    "clobTokenIds": '["yesDraw", "noDraw"]',
                },
                {
                    "question": "Will B beat A?",
                    "outcomes": '["Yes", "No"]',
                    "clobTokenIds": '["yesWinB", "noWinB"]',
                },
            ],
        }
        gs = bake.groups_c2(event)
        self.assertEqual(len(gs), 1)
        g = gs[0]
        self.assertEqual(g["kind"], "C2_double_chance")
        self.assertEqual(g["overlap_outcome"], "draw")
        assets = {leg["asset"] for leg in g["legs"]}
        # legs are the NO tokens of the two win markets (draw is the overlap)
        self.assertEqual(assets, {"noWinA", "noWinB"})
        self.assertNotIn("noDraw", assets)
        self.assertLess(g["low_threshold"], g["high_threshold"])

    def test_c2_bake_skips_ambiguous_event(self) -> None:
        bake = _load_bake_c2()
        # Extra Yes/No prop market -> not a clean 3-way -> no group emitted.
        event = {
            "slug": "soccer-a-vs-b-props",
            "title": "Soccer: A vs. B",
            "markets": [
                {"question": "Will A beat B?", "outcomes": '["Yes","No"]', "clobTokenIds": '["y1","n1"]'},
                {"question": "Will it end in a draw?", "outcomes": '["Yes","No"]', "clobTokenIds": '["y2","n2"]'},
                {"question": "Will B beat A?", "outcomes": '["Yes","No"]', "clobTokenIds": '["y3","n3"]'},
                {"question": "Will A score first?", "outcomes": '["Yes","No"]', "clobTokenIds": '["y4","n4"]'},
            ],
        }
        self.assertEqual(bake.groups_c2(event), [])

    def test_b1_bake_groups_from_event(self) -> None:
        bake = _load_bake()
        event = {
            "slug": "megaeth-airdrop-by",
            "title": "MegaETH airdrop by...?",
            "endDate": "2027-01-01T05:00:00Z",
            "markets": [
                {
                    "question": "Will MegaETH perform an airdrop by December 31, 2026?",
                    "endDate": "2027-01-01T05:00:00Z",
                    "outcomes": '["Yes", "No"]',
                    "clobTokenIds": '["yesDec", "noDec"]',
                },
                {
                    "question": "Will MegaETH perform an airdrop by June 30? ",
                    "endDate": "2026-07-01T04:00:00Z",
                    "outcomes": '["Yes", "No"]',
                    "clobTokenIds": '["yesJun", "noJun"]',
                },
            ],
        }
        gs = bake.groups_b1(event)
        self.assertEqual(len(gs), 1)
        g = gs[0]
        self.assertEqual(g["kind"], "B1_by_yes_no_by")
        roles = {leg["role"]: leg["asset"] for leg in g["legs"]}
        # later deadline (Dec 31) -> YES leg; earlier deadline (Jun 30) -> NO leg
        self.assertEqual(roles["yes_by_late"], "yesDec")
        self.assertEqual(roles["no_by_early"], "noJun")
        self.assertLess(g["low_threshold"], g["high_threshold"])

    def _write(self, catalog: dict) -> str:
        import json
        import tempfile

        fd = tempfile.NamedTemporaryFile(
            "w", suffix=".json", delete=False, encoding="utf-8"
        )
        json.dump(catalog, fd)
        fd.close()
        self._tmp.append(fd.name)
        return fd.name

    def setUp(self) -> None:
        self._tmp: list[str] = []

    def tearDown(self) -> None:
        import os

        for p in getattr(self, "_tmp", []):
            try:
                os.unlink(p)
            except OSError:
                pass


class CalendarHeldTests(unittest.TestCase):
    def test_event_end_closes_censored_open(self) -> None:
        path = Path(__file__).resolve().parents[1] / "scripts" / "stackables_calendar_held.py"
        spec = importlib.util.spec_from_file_location("stackables_calendar_held", path)
        mod = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = mod
        assert spec.loader
        spec.loader.exec_module(mod)

        # Formed mid-2026-W01; still censored open in activity, but event ended W02.
        eps = [
            {
                "wallet": "0xabc",
                "event_slug": "demo",
                "form_q": "100",
                "form_ts": 1767225600,  # 2026-01-01
                "end_ts": None,
                "censored": True,
                "event_end": "2026-01-10T00:00:00Z",
            }
        ]
        rows = mod.calendar_held(eps, asof_ts=1785400000)
        by = {r["year_week"]: r for r in rows}
        self.assertGreater(by["2026-W01"]["capital_held_form_q"], 0)
        self.assertEqual(by["2026-W03"]["capital_held_form_q"], 0.0)


if __name__ == "__main__":
    unittest.main()
