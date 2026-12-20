import unittest
from dataclasses import replace
from decimal import Decimal as D
from unittest.mock import patch

from okx_quant.backtest import (
    BacktestOpenPosition,
    BacktestReport,
    BacktestResult,
    _required_backtest_preload_candles,
    _run_xzzb_weekly_backtest,
    format_backtest_report,
)
from okx_quant.backtest_ui import _build_open_position_summary, _build_trade_tree_rows
from okx_quant.candle_continuity import bar_step_ms
from okx_quant.models import Candle, Instrument, StrategyConfig
from okx_quant.strategies.xzzb_weekly import WEEK


DAY = bar_step_ms("1D")


def _rows(step: int, count: int) -> list[Candle]:
    return [Candle(i * step, D("100"), D("105"), D("95"), D("100"), D("1"), True) for i in range(count)]


class TestXzzbWeeklyBacktest(unittest.TestCase):
    def setUp(self) -> None:
        self.config = StrategyConfig(
            inst_id="BTC-USDT-SWAP", bar="1D", ema_period=21, atr_period=10,
            atr_stop_multiplier=D("0"), atr_take_multiplier=D("0"), order_size=D("0"),
            trade_mode="cross", signal_mode="both", position_mode="net", environment="demo",
            tp_sl_trigger_type="mark", strategy_id="xzzb_weekly_b", risk_amount=D("100"),
            take_profit_mode="fixed", backtest_entry_slippage_rate=D("0"),
            backtest_exit_slippage_rate=D("0"),
        )
        self.instrument = Instrument(
            inst_id="BTC-USDT-SWAP", inst_type="SWAP", tick_size=D("0.1"),
            lot_size=D("0.01"), min_size=D("0.01"), state="live", settle_ccy="USDT",
            ct_val=D("0.01"), ct_mult=D("1"), ct_val_ccy="BTC",
        )

    def test_100u_atr_sizing_uses_swap_contract_value(self) -> None:
        rows = _rows(DAY, 301)
        weeks = _rows(WEEK, 300)
        with patch("okx_quant.strategies.xzzb_weekly.aligned_targets", return_value=[1] * len(rows)), patch(
            "okx_quant.indicators.atr", return_value=[D("10")] * len(rows)
        ):
            trades, terminal = _run_xzzb_weekly_backtest(
                rows, weeks, self.instrument, self.config, taker_fee_rate=D("0")
            )
        self.assertEqual(trades, [])
        self.assertIsNotNone(terminal)
        assert terminal is not None
        self.assertEqual(terminal.size, D("1000"))
        self.assertEqual(terminal.entry_ts, 10 * DAY)

    def test_start_boundary_uses_preload_only_for_indicators(self) -> None:
        rows = _rows(DAY, 301)
        weeks = _rows(WEEK, 300)
        start = 295 * DAY
        with patch("okx_quant.strategies.xzzb_weekly.aligned_targets", return_value=[1] * len(rows)), patch(
            "okx_quant.indicators.atr", return_value=[D("10")] * len(rows)
        ):
            trades, terminal = _run_xzzb_weekly_backtest(
                rows, weeks, self.instrument, self.config, taker_fee_rate=D("0"), start_ts=start,
                end_ts=300 * DAY,
            )
        self.assertEqual(trades, [])
        self.assertIsNotNone(terminal)
        assert terminal is not None
        self.assertEqual(terminal.entry_ts, start)

    def test_contract_multiplier_applies_to_pnl_and_fees(self) -> None:
        rows = _rows(DAY, 301)
        rows[11] = replace(rows[11], open=D("110"), high=D("115"))
        weeks = _rows(WEEK, 300)
        targets = [1] * 10 + [0] * (len(rows) - 10)
        with patch("okx_quant.strategies.xzzb_weekly.aligned_targets", return_value=targets), patch(
            "okx_quant.indicators.atr", return_value=[D("10")] * len(rows)
        ):
            trades, _terminal = _run_xzzb_weekly_backtest(
                rows, weeks, self.instrument, self.config, taker_fee_rate=D("0.001")
            )
        self.assertEqual(len(trades), 1)
        self.assertEqual(trades[0].size, D("1000"))
        self.assertEqual(trades[0].gross_pnl, D("100"))
        self.assertEqual(trades[0].total_fee, D("2.10000"))

    def test_range_preload_and_open_reports_do_not_advertise_a_synthetic_stop(self) -> None:
        self.assertGreaterEqual(_required_backtest_preload_candles(self.config), 200)
        candle = _rows(DAY, 1)[0]
        open_position = BacktestOpenPosition(
            signal="long", entry_index=0, entry_ts=0, current_ts=DAY, entry_price=D("100"),
            current_price=D("110"), stop_loss=D("90"), take_profit=D("100"),
            initial_stop_loss=D("90"), initial_take_profit=D("100"), size=D("10"),
            gross_pnl=D("100"), pnl=D("100"), risk_value=D("100"), r_multiple=D("1"),
        )
        report = BacktestReport(
            total_trades=0, win_trades=0, loss_trades=0, breakeven_trades=0,
            win_rate=D("0"), total_pnl=D("0"), average_pnl=D("0"), gross_profit=D("0"),
            gross_loss=D("0"), profit_factor=None, average_win=D("0"), average_loss=D("0"),
            profit_loss_ratio=None, average_r_multiple=D("0"), max_drawdown=D("0"),
        )
        result = BacktestResult(
            candles=[candle], trades=[], report=report, instrument=self.instrument,
            open_position=open_position, strategy_id="xzzb_weekly_b", bar="1D", atr_period=10,
        )

        text = format_backtest_report(result)
        self.assertIn("初始止损：未设置（ATR仅用于定仓）", text)
        self.assertIn("当前止损：未设置", text)
        self.assertIn("初始止盈：未启用", text)
        self.assertIn("保护=无（ATR仅用于定仓）", _build_open_position_summary(result))
        self.assertEqual(_build_trade_tree_rows(result)[0][1][4], "未设置")


if __name__ == "__main__":
    unittest.main()
