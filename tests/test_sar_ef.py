import unittest
from dataclasses import replace
from decimal import Decimal as D
from unittest.mock import Mock, patch

from okx_quant.models import Candle
from okx_quant.strategies.sar_ef import Plan, decisions, flips, simulate
from scripts.run_sar_ef import update


HOUR = 3600000
E = Plan("SOXL", "1H", "E", 10)
F = Plan("NVDA", "1H", "F", 20)


def bar(i, price=100, confirmed=True):
    p = D(price)
    return Candle(i * HOUR, p, p + 1, p - 1, p, D(10), confirmed)


class SarTest(unittest.TestCase):
    def test_flip_only_once_and_ignore_unconfirmed(self):
        rows = [bar(i, p) for i, p in enumerate([100, 105, 110, 90, 86, 120])]
        self.assertEqual(list(flips(rows)), [(3, -1), (5, 1)])
        rows[-1] = replace(rows[-1], confirmed=False)
        self.assertEqual(list(flips(rows)), [(3, -1)])

    def test_next_open_reversal_and_costs(self):
        rows = [bar(i, 100 + i) for i in range(51)] + [bar(51, 80), bar(52, 82), bar(53, 170)]
        pending = simulate(E, rows, [], 0)
        self.assertEqual(pending["holding"]["side"], -1)
        self.assertTrue(pending["pending"]["close_existing"])
        self.assertEqual(pending["pending"]["side"], 1)
        result = simulate(E, rows + [bar(54, 171, False)], [], 0)
        self.assertEqual(len(result["trades"]), 1)
        trade = result["trades"][0]
        self.assertEqual(trade["ts"], 52 * HOUR)
        self.assertEqual(trade["exit_ts"], 54 * HOUR)
        self.assertEqual(trade["entry"], 82 * D("0.9997"))
        self.assertEqual(trade["exit"], 171 * D("1.0003"))
        self.assertEqual(trade["exit_ts"], result["holding"]["ts"])
        self.assertEqual(result["holding"]["side"], 1)
        self.assertLess(trade["pnl"], -100)
        self.assertAlmostEqual(trade["fees"], (trade["entry"] + trade["exit"]) * trade["qty"] * D(".00036"),
                               places=12)

    def test_filter_blocks_reentry_but_not_exit(self):
        rows = [bar(i) for i in range(55)]
        rows[50] = bar(50, 110)
        rows[52] = bar(52, 105)
        with patch("okx_quant.strategies.sar_ef.flips", return_value=[(50, 1), (52, -1)]):
            result = simulate(E, rows, [], 0)
            self.assertEqual(len(result["trades"]), 1)
            self.assertIsNone(result["holding"])
            self.assertEqual(result["trades"][0]["qty"], D(100) / D("2.9"))
            self.assertFalse(simulate(E, rows, [], 52 * HOUR)["trades"])

    def test_higher_bar_cannot_be_used_before_close(self):
        rows = [bar(i) for i in range(56)]
        higher = [bar(i) for i in range(0, 56, 4)]
        with patch("okx_quant.strategies.sar_ef.flips", side_effect=[
            [(10, -1), (12, 1)], [(50, 1), (51, 1)]
        ]):
            events = list(decisions(F, rows, higher))
            self.assertEqual(events[0][2], 0)
            self.assertEqual(events[1][2], 50)
        with self.assertRaises(ValueError):
            list(decisions(F, rows, higher[:-1]))
        with self.assertRaises(ValueError):
            replace(F, bar="1D")

    def test_stale_filter_blocks_entry_with_exit_signal_available(self):
        rows = [bar(i) for i in range(56)]
        higher = [bar(i) for i in range(0, 48, 4)]
        with patch("okx_quant.strategies.sar_ef.flips", side_effect=[[(10, -1)], [(51, -1)]]):
            self.assertEqual(list(decisions(F, rows, higher, allow_stale_higher=True)), [(51, -1, 0)])

    def test_recover_pages_and_replace_unconfirmed(self):
        client = Mock()
        client.get_candles.return_value = [bar(3), bar(4, confirmed=False)]
        client.get_candles_history_before.return_value = [bar(1), bar(2)]
        seed = [bar(0), bar(1, 99, False)]
        rows = update(client, "NVDA", "1H", seed, 4 * HOUR)
        self.assertEqual(rows, [bar(i) for i in range(4)] + [bar(4, confirmed=False)])
        self.assertEqual(update(client, "NVDA", "1H", rows, 4 * HOUR), rows)
        client.get_candles_history_before.return_value = [bar(1)]
        with self.assertRaises(ValueError):
            update(client, "NVDA", "1H", seed, 4 * HOUR)
        self.assertFalse(seed[-1].confirmed)

    def test_missing_bars_and_short_history(self):
        with self.assertRaises(ValueError):
            simulate(E, [bar(0), bar(2)], [], 0)
        with self.assertRaises(ValueError):
            simulate(E, [bar(i) for i in range(50)], [], 0)
        with self.assertRaises(ValueError):
            replace(E, risk=D("NaN"))
