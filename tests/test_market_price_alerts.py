from decimal import Decimal
import unittest

from okx_quant.market_price_alerts import (PriceAlertRule, evaluate_price_alerts, parse_price_threshold,
    merge_price_cooldown_state, send_price_alerts)


class MarketPriceAlertTests(unittest.TestCase):
    def test_server_threshold_keeps_sub_one_decimal_value_and_precision(self):
        threshold = parse_price_threshold("0.9990")
        self.assertEqual(threshold, Decimal("0.9990"))
        self.assertEqual(format(threshold, "f"), "0.9990")

    def test_debt_only_check_preserves_price_cooldown_but_price_check_resets_recovered(self):
        state = {"debt:acct:SOL": 10.0, "price:OKSOL-SOL": 20.0}
        self.assertEqual(merge_price_cooldown_state(state, {}, replace_price_state=False), state)
        self.assertEqual(
            merge_price_cooldown_state(state, {}, replace_price_state=True),
            {"debt:acct:SOL": 10.0},
        )

    def test_price_crossing_repeats_30m_and_resets_after_recovery(self):
        rules = (PriceAlertRule("OKSOL-SOL", Decimal("0.99")),)
        events, state, _ = evaluate_price_alerts(rules, {"OKSOL-SOL": "0.98"}, {}, now=1000)
        self.assertEqual(len(events), 1)
        self.assertTrue(events[0].first_breached)
        events, state, _ = evaluate_price_alerts(rules, {"OKSOL-SOL": "0.97"}, state, now=2000)
        self.assertFalse(events)
        events, state, _ = evaluate_price_alerts(rules, {"OKSOL-SOL": "0.97"}, state, now=2800)
        self.assertEqual(len(events), 1)
        self.assertFalse(events[0].first_breached)
        events, state, _ = evaluate_price_alerts(rules, {"OKSOL-SOL": "1.00"}, state, now=2900)
        self.assertFalse(events)
        self.assertNotIn("OKSOL-SOL", state)
        events, _, _ = evaluate_price_alerts(rules, {"OKSOL-SOL": "0.98"}, state, now=3000)
        self.assertEqual(len(events), 1)
        self.assertTrue(events[0].first_breached)

    def test_unknown_quote_preserves_state_and_failed_email_retries(self):
        rules = (PriceAlertRule("BETH-ETH", Decimal("0.995")),)
        events, state, _ = evaluate_price_alerts(rules, {"BETH-ETH": None}, {}, now=10)
        self.assertFalse(events)
        self.assertFalse(state)
        calls = []
        state, _ = send_price_alerts(rules, {"BETH-ETH": "0.99"}, {}, lambda s, b: calls.append(s) or False, now=20)
        self.assertNotIn("BETH-ETH", state)
        state, _ = send_price_alerts(rules, {"BETH-ETH": "0.99"}, state, lambda s, b: calls.append(s) or True, now=21)
        self.assertEqual(len(calls), 2)
        self.assertEqual(state["BETH-ETH"], 21)


if __name__ == "__main__":
    unittest.main()
