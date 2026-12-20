import unittest
from dataclasses import replace
from decimal import Decimal as D
from unittest.mock import Mock, patch

from okx_quant.models import Candle
from okx_quant.strategies.xzzb_weekly import FEE, WEEK, colors, replay
from scripts.xzzb_weekly import refresh


DAY = WEEK // 7


def candles(step, count):
    return [Candle(i * step, D(100), D(105), D(95), D(100), D(1), True) for i in range(count)]


class TestWeeklyXzzb(unittest.TestCase):
    def setUp(self):
        self.weeks = candles(WEEK, 3)
        self.days = candles(DAY, 21)

    def simulate(self, end=21, risk=100):
        return replay(self.weeks, self.days, "1D", 10, D(risk), 0, end * DAY)

    def test_colors_and_confirmation(self):
        self.days[10] = replace(self.days[10], close=D(95))
        self.assertEqual(colors(self.days[:11])[-2:], [1, -1])
        self.days[10] = replace(self.days[10], confirmed=False)
        trades, pos, signal, _ = self.simulate(11)
        self.assertFalse(trades)
        self.assertIsNone(pos)
        self.assertEqual((signal.ts, signal.target, signal.size), (10 * DAY, 1, 10))

    def test_hold_without_resizing_or_intrabar_stops(self):
        self.days[10] = replace(self.days[10], low=D(1), high=D(199))
        trades, pos, signal, mark = self.simulate()
        self.assertEqual(trades, [])
        self.assertEqual((pos.ts, pos.size, signal.size), (10 * DAY, 10, 10))
        self.assertEqual(pos.pnl(mark, closed=False), -1000 * FEE)
        self.assertEqual(self.simulate(risk=50)[1].size, 5)

    def test_weekly_boundary_and_reversal(self):
        with patch("okx_quant.strategies.xzzb_weekly.colors",
                   side_effect=[[1, -1, 1], [1] * 13 + [-1] * 8]):
            trades, pos, signal, _ = self.simulate()
        self.assertEqual(len(trades), 1)
        old, ts, _, pnl = trades[0]
        self.assertEqual((old.side, ts, pnl), (1, 14 * DAY, -2000 * FEE))
        self.assertEqual((pos.side, pos.ts), (-1, ts))
        self.assertEqual((signal.target, signal.week_end), (0, 21 * DAY))

    def test_exit_then_wait_for_alignment(self):
        with patch("okx_quant.strategies.xzzb_weekly.colors",
                   side_effect=[[1, 1, 1], [1] * 11 + [-1] * 4 + [1] * 6]):
            trades, pos, _, _ = self.simulate()
        self.assertEqual(len(trades), 1)
        # Index 11 turns green at its close, hence the exit at open 12.
        self.assertEqual(trades[0][1], 12 * DAY)
        self.assertEqual(pos.ts, 16 * DAY)

    def test_reject_gap_invalid_risk_and_stale_week(self):
        with self.assertRaises(ValueError):
            self.simulate(risk=0)
        self.weeks = self.weeks[:1]
        with self.assertRaisesRegex(ValueError, "周线"):
            self.simulate()
        del self.days[12]
        with self.assertRaisesRegex(ValueError, "缺失"):
            self.simulate()

    def test_refresh_paginates_and_skips_incomplete(self):
        client = Mock()
        client.get_candles_history_before.side_effect = [
            [self.days[12], self.days[13], replace(self.days[14], confirmed=False)],
            self.days[9:12],
        ]
        result = refresh(client, "BTC", "1D", self.days[:10], 14 * DAY + 1)
        self.assertEqual(result, self.days[:14])
        client.get_candles_history_before.side_effect = [[], [self.days[14]]]
        with self.assertRaises(ValueError):
            refresh(client, "BTC", "1D", result, 15 * DAY)
        self.assertEqual(refresh(client, "BTC", "1D", result, 15 * DAY), self.days[:15])
