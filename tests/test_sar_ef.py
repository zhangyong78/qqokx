import unittest
from dataclasses import replace
from decimal import Decimal as D
from math import sin
from unittest.mock import Mock, patch

from okx_quant.backtest import _run_sar_ef_backtest, run_backtest
from okx_quant.models import Candle, Instrument, StrategyConfig
from okx_quant.strategies.sar_ef import (
    Plan, atr_stop_price, atr_stop_touched, decisions, flips, simulate,
)
from scripts.run_sar_ef import update


HOUR = 3600000
E = Plan("SOXL", "1H", "E", 10)
F = Plan("NVDA", "1H", "F", 20)


def bar(i, price=100, confirmed=True):
    p = D(price)
    return Candle(i * HOUR, p, p + 1, p - 1, p, D(10), confirmed)


def extreme_market_rows(count=420):
    rows = []
    close = D("100")
    for index in range(count):
        if index < 75:
            change = D("0.004")
        elif index < 145:
            change = D("-0.006")
        elif index < 205:
            change = D(str(sin(index * 0.7) * 0.003))
        elif index == 205:
            change = D("-0.35")
        elif index < 250:
            change = D("-0.012")
        elif index == 250:
            change = D("0.65")
        elif index < 310:
            change = D("0.009")
        elif index == 310:
            change = D("-0.40")
        elif index < 360:
            change = D("-0.008")
        elif index == 360:
            change = D("0.75")
        else:
            change = D("0.003")
        gap = (D("-0.03") if index in (205, 310)
               else D("0.04") if index in (250, 360) else D("0"))
        open_price = close * (D("1") + gap)
        close = open_price * (D("1") + change)
        wick = D("0.35") if index in (205, 250, 310, 360) else D("0.012")
        rows.append(Candle(
            index * HOUR,
            open_price,
            max(open_price, close) * (D("1") + wick),
            min(open_price, close) * (D("1") - wick),
            close,
            D("100"),
            True,
        ))
    return rows


class SarTest(unittest.TestCase):
    def test_three_atr_stop_is_fixed_from_entry_for_both_directions(self):
        self.assertEqual(atr_stop_price(D("100"), D("10"), 1), D("70"))
        self.assertEqual(atr_stop_price(D("100"), D("10"), -1), D("130"))
        self.assertTrue(atr_stop_touched(D("70"), 1, high=D("101"), low=D("70")))
        self.assertTrue(atr_stop_touched(D("130"), -1, high=D("130"), low=D("99")))
        self.assertFalse(atr_stop_touched(D("70"), 1, high=D("101"), low=D("70.01")))
        self.assertFalse(atr_stop_touched(D("130"), -1, high=D("129.99"), low=D("99")))

    def test_backtest_atr_stop_waits_for_new_sar_event_to_reenter(self):
        rows = [bar(i) for i in range(56)]
        rows[51] = Candle(51 * HOUR, D("100"), D("101"), D("92"), D("96"), D("10"), True)
        rows[52] = Candle(52 * HOUR, D("100"), D("101"), D("99"), D("100"), D("10"), True)
        instrument = Instrument(
            "BTC-USDT-SWAP", "SWAP", D("0.1"), D("0.01"), D("0.01"), "live",
            settle_ccy="USDT", ct_val=D("0.01"), ct_mult=D("1"), ct_val_ccy="BTC",
        )
        config = StrategyConfig(
            inst_id=instrument.inst_id, bar="1H", ema_period=50, atr_period=10,
            atr_stop_multiplier=D("0"), atr_take_multiplier=D("0"), order_size=D("0"),
            trade_mode="cross", signal_mode="both", position_mode="net", environment="demo",
            tp_sl_trigger_type="last", strategy_id="sar_ef", risk_amount=D("100"), sar_version="E",
        )
        with patch("okx_quant.backtest.sar_ef.decisions", return_value=[
            (50, 1, D("10")),
        ]):
            trades, terminal = _run_sar_ef_backtest(rows, instrument, config, [], D("0"), D("0"))
        self.assertEqual(len(trades), 1)
        self.assertEqual(trades[0].exit_reason, "atr_3x_stop")
        self.assertEqual(trades[0].exit_price, D("94.00"))
        self.assertIsNone(terminal)
        with patch("okx_quant.backtest.sar_ef.decisions", return_value=[
            (50, 1, D("10")), (53, -1, D("10")),
        ]):
            trades, terminal = _run_sar_ef_backtest(rows, instrument, config, [], D("0"), D("0"))
        self.assertEqual(trades[0].exit_reason, "atr_3x_stop")
        self.assertEqual(terminal.signal, "short")
        short_rows = list(rows)
        short_rows[51] = Candle(51 * HOUR, D("100"), D("108"), D("99"), D("106"), D("10"), True)
        with patch("okx_quant.backtest.sar_ef.decisions", return_value=[
            (50, -1, D("10")),
        ]):
            trades, terminal = _run_sar_ef_backtest(short_rows, instrument, config, [], D("0"), D("0"))
        self.assertEqual(trades[0].exit_reason, "atr_3x_stop")
        self.assertEqual(trades[0].exit_price, D("106.00"))
        self.assertIsNone(terminal)

    def test_atr_stop_gap_fills_at_open_and_intrabar_fills_at_stop(self):
        instrument = Instrument(
            "BTC-USDT-SWAP", "SWAP", D("0.1"), D("0.01"), D("0.01"), "live",
            settle_ccy="USDT", ct_val=D("0.01"), ct_mult=D("1"), ct_val_ccy="BTC",
        )
        config = StrategyConfig(
            inst_id=instrument.inst_id, bar="1H", ema_period=50, atr_period=10,
            atr_stop_multiplier=D("0"), atr_take_multiplier=D("0"), order_size=D("0"),
            trade_mode="cross", signal_mode="both", position_mode="net", environment="demo",
            tp_sl_trigger_type="last", strategy_id="sar_ef", risk_amount=D("100"), sar_version="E",
        )
        cases = (
            (1, True, D("60"), D("58")),
            (1, False, D("100"), D("69")),
            (-1, True, D("140"), D("142")),
            (-1, False, D("100"), D("131")),
        )
        for side, gap, open_price, extreme in cases:
            with self.subTest(side=side, gap=gap):
                rows = [bar(i) for i in range(52)]
                if side > 0:
                    rows.append(Candle(52 * HOUR, open_price, D("101"), extreme, D("95"), D("10"), True))
                else:
                    rows.append(Candle(52 * HOUR, open_price, extreme, D("99"), D("105"), D("10"), True))
                signal = [(50, side, D("10"))]
                with patch("okx_quant.strategies.sar_ef.decisions", return_value=signal):
                    paper = simulate(E, rows, [], 0)
                paper_trade = paper["trades"][0]
                expected_paper_raw = open_price if gap else paper_trade["stop"]
                self.assertEqual(
                    paper_trade["exit"], expected_paper_raw * (D("1") - side * D("0.0003")),
                )

                # The engine path uses its signal-time ATR (2 here), so its stop is 94/106.
                engine_rows = [bar(i) for i in range(52)]
                if side > 0:
                    engine_rows.append(Candle(52 * HOUR, open_price, D("101"), extreme, D("95"), D("10"), True))
                else:
                    engine_rows.append(Candle(52 * HOUR, open_price, extreme, D("99"), D("105"), D("10"), True))
                with patch("okx_quant.backtest.sar_ef.decisions", return_value=signal), \
                        patch("okx_quant.backtest.determine_order_size", return_value=D("1")), \
                        patch("okx_quant.backtest._apply_slippage_price", side_effect=lambda price, **kwargs: price):
                    engine_trades, _ = _run_sar_ef_backtest(
                        engine_rows, instrument, config, [], D("0"), D("0"),
                    )
                self.assertEqual(engine_trades[0].exit_reason, "atr_3x_stop")
                self.assertEqual(engine_trades[0].exit_price, open_price if gap else D("100") - side * D("6"))

        legacy_rows = [bar(i) for i in range(52)]
        legacy_rows.append(Candle(52 * HOUR, D("60"), D("61"), D("59"), D("60"), D("10"), True))
        with patch("okx_quant.strategies.sar_ef.decisions", return_value=[(50, 1, D("10"))]):
            legacy = simulate(E, legacy_rows, [], 0, legacy=True)
        self.assertEqual(legacy["trades"][0]["exit"], D("70"))

    def test_extreme_gap_and_wick_replay_for_both_versions(self):
        primary = extreme_market_rows()
        higher = []
        for start in range(0, len(primary), 4):
            group = primary[start:start + 4]
            higher.append(Candle(
                group[0].ts,
                group[0].open,
                max(candle.high for candle in group),
                min(candle.low for candle in group),
                group[-1].close,
                sum((candle.volume for candle in group), D("0")),
                True,
            ))
        instrument = Instrument(
            "BTC-USDT-SWAP", "SWAP", D("0.1"), D("1"), D("1"), "live",
            settle_ccy="USDT", ct_val=D("0.01"), ct_mult=D("1"), ct_val_ccy="BTC",
        )

        class SyntheticClient:
            def get_instrument(self, inst_id, prefer_cached=True):
                return instrument

            def get_candles_history(self, inst_id, period, limit=200):
                return (primary if period == "1H" else higher)[-limit:]

        for version in ("E", "F"):
            config = StrategyConfig(
                inst_id=instrument.inst_id, bar="1H", ema_period=50, trend_ema_period=55,
                atr_period=20, atr_stop_multiplier=D("0"), atr_take_multiplier=D("0"),
                order_size=D("0"), trade_mode="cross", signal_mode="both", position_mode="net",
                environment="demo", tp_sl_trigger_type="last", strategy_id="sar_ef",
                sar_version=version, risk_amount=D("100"), tp_sl_mode="local_trade",
            )
            with self.subTest(version=version):
                result = run_backtest(
                    SyntheticClient(), config, candle_limit=10_000,
                    maker_fee_rate=D("0.00015"), taker_fee_rate=D("0.00036"),
                )
                self.assertGreater(result.report.total_trades, 0)
                self.assertEqual({trade.signal for trade in result.trades}, {"long", "short"})
                self.assertTrue(all(trade.exit_reason in {"sar_flip", "atr_3x_stop"}
                                    for trade in result.trades))
                self.assertTrue(all(
                    trade.entry_price.is_finite() and trade.exit_price.is_finite()
                    and trade.entry_price > 0 and trade.exit_price > 0
                    and trade.size.is_finite() and trade.size > 0 and trade.pnl.is_finite()
                    for trade in result.trades
                ))

    def test_flip_only_once_and_ignore_unconfirmed(self):
        rows = [bar(i, p) for i, p in enumerate([100, 105, 110, 90, 86, 120])]
        self.assertEqual(list(flips(rows)), [(3, -1), (5, 1)])
        rows[-1] = replace(rows[-1], confirmed=False)
        self.assertEqual(list(flips(rows)), [(3, -1)])

    def test_next_open_reversal_and_costs(self):
        rows = [bar(i, 100 + i) for i in range(51)] + [bar(51, 80), bar(52, 82), bar(53, 90)]
        size = D(100) / D("8.9")
        signals = [(51, -1, size), (53, 1, size)]
        with patch("okx_quant.strategies.sar_ef.decisions", return_value=signals):
            pending = simulate(E, rows, [], 0)
        self.assertEqual(pending["holding"]["side"], -1)
        self.assertTrue(pending["pending"]["close_existing"])
        self.assertEqual(pending["pending"]["side"], 1)
        with patch("okx_quant.strategies.sar_ef.decisions", return_value=signals):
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
