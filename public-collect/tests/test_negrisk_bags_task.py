"""Unit tests for polymarket_negrisk_bags reduce / bake helpers (no network)."""

from __future__ import annotations

import json
import unittest
from decimal import Decimal

from public_collect.negrisk_detect import event_spec_from_gamma
from public_collect.tasks.base import TaskContext, WorkItem
from public_collect.tasks.polymarket_negrisk_bags import (
    PolymarketNegriskBagsTask,
    spec_from_dict,
    spec_to_dict,
)


def _gamma_event() -> dict:
    return {
        "slug": "demo-negrisk",
        "title": "Demo NegRisk Event",
        "negRisk": True,
        "endDate": "2026-08-15T00:00:00Z",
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


class NegriskBagsTaskTests(unittest.TestCase):
    def test_spec_roundtrip(self) -> None:
        spec = event_spec_from_gamma(_gamma_event())
        assert spec is not None
        again = spec_from_dict(spec_to_dict(spec))
        self.assertEqual(again.yes_assets, spec.yes_assets)
        self.assertEqual(again.event_slug, "demo-negrisk")

    def test_discover_from_explicit_wallets_uses_baked_specs(self) -> None:
        task = PolymarketNegriskBagsTask()
        spec = event_spec_from_gamma(_gamma_event())
        assert spec is not None
        ctx = TaskContext(
            shard_index=0,
            shard_count=1,
            config={
                "wallets": ["0xaaa", "0xBBB", "0xaaa"],
                "event_specs": [spec_to_dict(spec)],
            },
        )
        items = task.discover(ctx)
        self.assertEqual([i.item_id for i in items], ["0xaaa", "0xBBB"])
        baked = task.bake_config(ctx)
        self.assertEqual(baked["event_slug_count"], 1)

    def test_reduce_flattens_bags(self) -> None:
        task = PolymarketNegriskBagsTask()
        ctx = TaskContext(shard_index=0, shard_count=1, config={})
        records = [
            {
                "wallet": "0x1",
                "bag_count": 1,
                "bags": [
                    {
                        "wallet": "0x1",
                        "event_slug": "e1",
                        "matched_q": "100",
                        "edge": "5",
                        "mark_value": "90",
                        "days_to_end": 20.0,
                        "exit_class": "open",
                    }
                ],
            },
            {
                "wallet": "0x2",
                "bag_count": 0,
                "bags": [],
            },
            {"wallet": "0x3", "error": "HTTPError: 429"},
        ]
        summary = task.reduce(records, ctx)
        self.assertEqual(summary["wallets_scanned"], 3)
        self.assertEqual(summary["wallets_with_bags"], 1)
        self.assertEqual(summary["bags_found"], 1)
        self.assertEqual(summary["errors"], 1)
        self.assertEqual(summary["q_max"], "100")
        self.assertEqual(summary["exit_counts"].get("open"), 1)
        self.assertEqual(summary["horizon_buckets"].get("7d_to_30d"), 1)
        self.assertEqual(len(summary["survivor_candidates"]), 1)

    def test_run_item_detects_bag_with_stubbed_io(self) -> None:
        task = PolymarketNegriskBagsTask()
        spec = event_spec_from_gamma(_gamma_event())
        assert spec is not None
        ctx = TaskContext(
            shard_index=0,
            shard_count=1,
            config={
                "event_specs": [spec_to_dict(spec)],
                "minimum_q": "10",
                "classify_exit": False,
            },
        )

        positions = [
            {
                "asset": "ya",
                "outcome": "Yes",
                "negativeRisk": True,
                "size": 100,
                "avgPrice": 0.20,
                "currentValue": 25,
            },
            {
                "asset": "yb",
                "outcome": "Yes",
                "negativeRisk": True,
                "size": 80,
                "avgPrice": 0.25,
                "currentValue": 30,
            },
            {
                "asset": "yc",
                "outcome": "Yes",
                "negativeRisk": True,
                "size": 120,
                "avgPrice": 0.30,
                "currentValue": 40,
            },
        ]

        import public_collect.tasks.polymarket_negrisk_bags as mod

        original = mod.positions_for_wallet
        mod.positions_for_wallet = lambda wallet, *, min_interval_s: positions  # type: ignore[assignment]
        try:
            record = task.run_item(
                WorkItem(item_id="0xabc", payload={"wallet": "0xabc"}), ctx
            )
        finally:
            mod.positions_for_wallet = original  # type: ignore[assignment]

        self.assertEqual(record["bag_count"], 1)
        self.assertEqual(Decimal(record["bags"][0]["matched_q"]), Decimal("80"))
        self.assertEqual(Decimal(record["bags"][0]["edge"]), Decimal("20.00"))

    def test_run_item_activity_mode_always_fetches_without_bags(self) -> None:
        task = PolymarketNegriskBagsTask()
        spec = event_spec_from_gamma(_gamma_event())
        assert spec is not None
        ctx = TaskContext(
            shard_index=0,
            shard_count=1,
            config={
                "event_specs": [spec_to_dict(spec)],
                "minimum_q": "10",
                "classify_exit": True,
                "activity_mode": "always",
                "activity_limit": 0,
            },
        )
        import public_collect.tasks.polymarket_negrisk_bags as mod

        calls: list[int] = []

        def fake_positions(wallet, *, min_interval_s):  # noqa: ARG001
            return []

        def fake_activity(wallet, *, limit, min_interval_s):  # noqa: ARG001
            calls.append(limit)
            return [{"type": "TRADE", "asset": "ya", "side": "BUY", "size": 1}]

        orig_p, orig_a = mod.positions_for_wallet, mod.activity_for_wallet
        mod.positions_for_wallet = fake_positions  # type: ignore[assignment]
        mod.activity_for_wallet = fake_activity  # type: ignore[assignment]
        try:
            record = task.run_item(
                WorkItem(item_id="0xabc", payload={"wallet": "0xabc"}), ctx
            )
        finally:
            mod.positions_for_wallet = orig_p  # type: ignore[assignment]
            mod.activity_for_wallet = orig_a  # type: ignore[assignment]

        self.assertEqual(calls, [0])
        self.assertEqual(record["bag_count"], 0)
        self.assertEqual(record["activity_count"], 1)
        self.assertEqual(record["activity_mode"], "always")
        self.assertEqual(record.get("activity_persist"), "none")
        self.assertNotIn("activity", record)

    def test_run_item_persists_compact_activity_and_positions(self) -> None:
        task = PolymarketNegriskBagsTask()
        spec = event_spec_from_gamma(_gamma_event())
        assert spec is not None
        ctx = TaskContext(
            shard_index=0,
            shard_count=1,
            config={
                "event_specs": [spec_to_dict(spec)],
                "minimum_q": "10",
                "classify_exit": False,
                "activity_mode": "always",
                "activity_limit": 0,
                "activity_persist": "compact",
                "positions_persist": "compact",
            },
        )
        import public_collect.tasks.polymarket_negrisk_bags as mod

        positions = [
            {
                "asset": "ya",
                "outcome": "Yes",
                "size": 10,
                "avgPrice": 0.2,
                "bio": "drop-me",
                "icon": "drop-me",
            }
        ]
        activity = [
            {
                "type": "TRADE",
                "asset": "ya",
                "side": "BUY",
                "size": 1,
                "timestamp": 123,
                "conditionId": "c1",
                "bio": "drop-me",
                "profileImage": "drop-me",
                "title": "drop-me",
            }
        ]

        orig_p, orig_a = mod.positions_for_wallet, mod.activity_for_wallet
        mod.positions_for_wallet = lambda wallet, *, min_interval_s: positions  # type: ignore[assignment]
        mod.activity_for_wallet = lambda wallet, *, limit, min_interval_s: activity  # type: ignore[assignment]
        try:
            record = task.run_item(
                WorkItem(item_id="0xabc", payload={"wallet": "0xabc"}), ctx
            )
        finally:
            mod.positions_for_wallet = orig_p  # type: ignore[assignment]
            mod.activity_for_wallet = orig_a  # type: ignore[assignment]

        self.assertEqual(record["activity_persist"], "compact")
        self.assertEqual(record["positions_persist"], "compact")
        self.assertEqual(len(record["activity"]), 1)
        self.assertEqual(record["activity"][0]["type"], "TRADE")
        self.assertNotIn("bio", record["activity"][0])
        self.assertNotIn("title", record["activity"][0])
        self.assertEqual(record["positions"][0]["asset"], "ya")
        self.assertNotIn("bio", record["positions"][0])

    def test_run_item_bags_only_skips_activity_without_bags(self) -> None:
        task = PolymarketNegriskBagsTask()
        spec = event_spec_from_gamma(_gamma_event())
        assert spec is not None
        ctx = TaskContext(
            shard_index=0,
            shard_count=1,
            config={
                "event_specs": [spec_to_dict(spec)],
                "minimum_q": "10",
                "classify_exit": True,
                "activity_mode": "bags_only",
            },
        )
        import public_collect.tasks.polymarket_negrisk_bags as mod

        called = {"activity": False}

        def fake_positions(wallet, *, min_interval_s):  # noqa: ARG001
            return []

        def fake_activity(wallet, *, limit, min_interval_s):  # noqa: ARG001
            called["activity"] = True
            return [{"type": "TRADE"}]

        orig_p, orig_a = mod.positions_for_wallet, mod.activity_for_wallet
        mod.positions_for_wallet = fake_positions  # type: ignore[assignment]
        mod.activity_for_wallet = fake_activity  # type: ignore[assignment]
        try:
            record = task.run_item(
                WorkItem(item_id="0xabc", payload={"wallet": "0xabc"}), ctx
            )
        finally:
            mod.positions_for_wallet = orig_p  # type: ignore[assignment]
            mod.activity_for_wallet = orig_a  # type: ignore[assignment]

        self.assertFalse(called["activity"])
        self.assertEqual(record["activity_count"], 0)
        self.assertEqual(record["activity_mode"], "bags_only")


if __name__ == "__main__":
    unittest.main()
