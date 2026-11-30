"""Unit tests for NegRisk temporal bag reconstruction."""

from __future__ import annotations

import importlib.util
import unittest
from decimal import Decimal
from pathlib import Path


def _load():
    import sys

    path = Path(__file__).resolve().parents[1] / "scripts" / "negrisk_temporal_study.py"
    spec = importlib.util.spec_from_file_location("negrisk_temporal_study", path)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


class TemporalStudyTests(unittest.TestCase):
    def test_formation_and_sell_unwind(self) -> None:
        mod = _load()
        a1, a2, a3 = "111", "222", "333"
        events = {
            "evt": mod.EventSpec(
                slug="evt",
                title="Evt",
                yes_assets=(a1, a2, a3),
                end_date="2026-12-31T00:00:00Z",
            )
        }
        asset_to_events = {a1: ["evt"], a2: ["evt"], a3: ["evt"]}
        activity = [
            {"type": "TRADE", "side": "BUY", "asset": a1, "size": 50, "timestamp": 1000},
            {"type": "TRADE", "side": "BUY", "asset": a2, "size": 40, "timestamp": 1100},
            # bag completes at 1200 with q=30
            {"type": "TRADE", "side": "BUY", "asset": a3, "size": 30, "timestamp": 1200},
            # sell one leg below completeness
            {"type": "TRADE", "side": "SELL", "asset": a2, "size": 40, "timestamp": 1200 + 3 * 86400},
        ]
        eps = mod.reconstruct_episodes(
            "0xabc",
            activity,
            events=events,
            asset_to_events=asset_to_events,
            min_q=Decimal("1"),
        )
        self.assertEqual(len(eps), 1)
        ep = eps[0]
        self.assertEqual(ep.form_ts, 1200)
        self.assertEqual(ep.end_ts, 1200 + 3 * 86400)
        self.assertEqual(Decimal(ep.form_q), Decimal("30"))
        self.assertEqual(ep.end_reason, "sell")
        self.assertAlmostEqual(ep.hold_days() or -1, 3.0)

    def test_still_open_censored(self) -> None:
        mod = _load()
        a1, a2 = "a", "b"
        events = {
            "e": mod.EventSpec(slug="e", title="E", yes_assets=(a1, a2), end_date=None)
        }
        asset_to_events = {a1: ["e"], a2: ["e"]}
        activity = [
            {"type": "TRADE", "side": "BUY", "asset": a1, "size": 10, "timestamp": 1},
            {"type": "TRADE", "side": "BUY", "asset": a2, "size": 12, "timestamp": 2},
        ]
        eps = mod.reconstruct_episodes(
            "0x1",
            activity,
            events=events,
            asset_to_events=asset_to_events,
        )
        self.assertEqual(len(eps), 1)
        self.assertTrue(eps[0].censored)
        self.assertIsNone(eps[0].end_ts)

    def test_survival_vs_expiry_fraction(self) -> None:
        mod = _load()
        # form at t=0, event ends at 10d; hold 5d → f=0.5
        ep = mod.BagEpisode(
            wallet="0x1",
            event_slug="e",
            event_title="E",
            n_outcomes=3,
            form_ts=1_700_000_000,
            end_ts=1_700_000_000 + 5 * 86400,
            end_reason="sell",
            form_q="10",
            peak_q="10",
            last_q="10",
            event_end="2023-12-07T00:00:00Z",  # overwritten below via parse path
            censored=False,
        )
        # Build end_date exactly 10 days after form
        from datetime import datetime, timezone

        form = 1_700_000_000
        end = form + 10 * 86400
        ep = mod.BagEpisode(
            wallet="0x1",
            event_slug="e",
            event_title="E",
            n_outcomes=3,
            form_ts=form,
            end_ts=form + 5 * 86400,
            end_reason="sell",
            form_q="10",
            peak_q="12",
            last_q="10",
            event_end=datetime.fromtimestamp(end, tz=timezone.utc).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            ),
            censored=False,
        )
        out = mod.survival_vs_expiry_fraction(
            [ep], fractions=[0.0, 0.25, 0.5, 0.75, 1.0], asof_ts=form + 30 * 86400
        )
        self.assertEqual(out["n_eligible"], 1)
        by = {r["frac_expiry_elapsed"]: r["S"] for r in out["horizons"]}
        self.assertEqual(by[0.0], 1.0)
        self.assertEqual(by[0.5], 1.0)
        self.assertEqual(by[0.75], 0.0)


if __name__ == "__main__":
    unittest.main()
