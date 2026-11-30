import unittest
from decimal import Decimal

from public_collect.tasks.kalshi_markets import KalshiMarketsTask, _market_record


class KalshiMarketsTests(unittest.TestCase):
    def test_market_record_spread(self):
        row = _market_record(
            {
                "ticker": "TEST-YES",
                "event_ticker": "TEST",
                "title": "Example",
                "status": "active",
                "volume_fp": "10.5",
                "volume_24h_fp": "1.2",
                "open_interest_fp": "9",
                "liquidity_dollars": "100.00",
                "yes_bid_dollars": "0.40",
                "yes_ask_dollars": "0.45",
                "last_price_dollars": "0.42",
            }
        )
        self.assertEqual(row["ticker"], "TEST-YES")
        self.assertEqual(Decimal(row["spread_dollars"]), Decimal("0.05"))

    def test_reduce_sums_and_role(self):
        task = KalshiMarketsTask()
        from public_collect.tasks.base import TaskContext

        report = task.reduce(
            [
                {
                    "volume_fp": "10",
                    "volume_24h_fp": "2",
                    "open_interest_fp": "8",
                    "liquidity_dollars": "1",
                    "ticker": "A",
                    "title": "a",
                },
                {
                    "volume_fp": "5",
                    "volume_24h_fp": "1",
                    "open_interest_fp": "4",
                    "liquidity_dollars": "2",
                    "ticker": "B",
                    "title": "b",
                },
            ],
            TaskContext(0, 1, {}),
        )
        self.assertEqual(report["markets"], 2)
        self.assertEqual(Decimal(report["volume_fp_sum"]), Decimal("15"))
        self.assertIn("not a vault custody", report["role"])
        self.assertEqual(report["top_by_volume"][0]["ticker"], "A")


if __name__ == "__main__":
    unittest.main()
