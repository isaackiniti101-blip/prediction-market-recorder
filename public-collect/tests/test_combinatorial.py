import unittest
from decimal import Decimal

from public_collect.tasks.polymarket_combinatorial import evaluate_event


class CombinatorialEvalTests(unittest.TestCase):
    def test_flags_sum_below_one(self):
        event = {
            "markets": [
                {"question": "A", "bestAsk": "0.20", "closed": False},
                {"question": "B", "bestAsk": "0.25", "closed": False},
                {"question": "C", "bestAsk": "0.30", "closed": False},
            ]
        }
        result = evaluate_event(event)
        self.assertEqual(result["n_legs"], 3)
        self.assertTrue(result["flag_sum_below_one"])
        self.assertEqual(Decimal(result["yes_ask_sum"]), Decimal("0.75"))
        self.assertEqual(Decimal(result["gap_to_one"]), Decimal("0.25"))

    def test_no_flag_when_sum_near_one(self):
        event = {
            "markets": [
                {"question": "A", "outcomePrices": '["0.40", "0.60"]'},
                {"question": "B", "outcomePrices": '["0.35", "0.65"]'},
                {"question": "C", "outcomePrices": '["0.30", "0.70"]'},
            ]
        }
        result = evaluate_event(event)
        self.assertFalse(result["flag_sum_below_one"])

    def test_missing_prices(self):
        event = {"markets": [{"question": "A"}, {"question": "B", "bestAsk": "0.1"}]}
        result = evaluate_event(event)
        self.assertEqual(result["missing_prices"], 1)
        self.assertIsNone(result["gap_to_one"])
        self.assertFalse(result["flag_sum_below_one"])


if __name__ == "__main__":
    unittest.main()
