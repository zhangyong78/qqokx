import tempfile
import unittest
from dataclasses import replace
from decimal import Decimal as D
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from okx_quant.engine import StrategyEngine
from okx_quant.models import Candle, Credentials, Instrument, StrategyConfig


HOUR = 3_600_000
INSTRUMENT = Instrument("BTC-USDT-SWAP", "SWAP", D("0.1"), D("0.01"), D("0.01"), "live",
                        settle_ccy="USDT", ct_val=D("0.01"), ct_mult=D("1"), ct_val_ccy="BTC")
CREDS = Credentials("mock-key", "mock-secret", "mock-pass")


def config(bar="1H"):
    return StrategyConfig(
        inst_id="BTC-USDT-SWAP", bar=bar, ema_period=50, atr_period=10,
        atr_stop_multiplier=D("2"), atr_take_multiplier=D("3"), order_size=D("1"),
        trade_mode="cross", signal_mode="both", position_mode="net",
        environment="demo", tp_sl_trigger_type="mark", strategy_id="sar_ef",
        risk_amount=D("100"), sar_version="E", poll_seconds=1,
    )


class StopAfterWait:
    def __init__(self):
        self.stopped = False

    def is_set(self):
        return self.stopped

    def wait(self, _seconds):
        self.stopped = True


class SarLiveIntentTest(unittest.TestCase):
    def make_engine(self, candles):
        client = SimpleNamespace(
            get_account_config=Mock(return_value=SimpleNamespace(
                position_mode="net_mode", raw={"uid": "mock-account"},
            )),
            get_pending_orders=Mock(return_value=[]),
        )
        engine = StrategyEngine(client, lambda _message: None)
        engine._get_positions_with_retry = Mock(return_value=[])
        engine._get_candles_with_retry = Mock(return_value=candles)
        engine._stop_event = StopAfterWait()
        return engine

    def run_engine(self, engine, cfg, state):
        from okx_quant import sar_live_state

        with tempfile.TemporaryDirectory() as directory:
            state_file = Path(directory) / "sar.json"
            sar_live_state.write_state(state_file, state)
            with patch("okx_quant.live_instrument_lock.state_dir_path", return_value=Path(directory)), \
                 patch.object(sar_live_state, "state_path", return_value=state_file):
                engine._run_sar_ef_local_strategy(CREDS, cfg, INSTRUMENT, INSTRUMENT)
            return sar_live_state.read_state(state_file)

    def test_timeframe_change_discards_only_incompatible_primary_cursor(self):
        candles = [Candle(i * 4 * HOUR, D("100"), D("101"), D("99"), D("100"), D("1"), True)
                   for i in range(56)]
        engine = self.make_engine(candles)
        messages = []
        engine._logger = messages.append
        old_state = {
            "signature": ["1H", "E", 14, "100", "cross", "net"],
            "last": 53 * HOUR,
            "startup_entry_skip_done": True,
            "unrelated_state": "keep",
        }

        state = self.run_engine(engine, config("4H"), old_state)

        self.assertEqual(state["signature"], ["4H", "E", 10, "100", "cross", "net"])
        self.assertEqual(state["last"], candles[-1].ts)
        self.assertEqual(state["last"] % (4 * HOUR), 0)
        self.assertFalse(state["startup_entry_skip_done"])
        self.assertEqual(state["unrelated_state"], "keep")
        self.assertTrue(any("重置不兼容的主周期时间游标" in message for message in messages))

    def test_newer_filter_blocked_flip_cancels_delayed_same_side_intent(self):
        candles = [Candle(i * HOUR, D("100"), D("101"), D("99"), D("100"), D("1"), True)
                   for i in range(55)]
        engine = self.make_engine(candles)
        engine._place_entry_order = Mock()
        engine._estimate_trade_entry_price_with_retry = Mock(return_value=D("100"))
        old_state = {
            "signature": ["1H", "E", 10, "100", "cross", "net"],
            "last": 52 * HOUR,
            "startup_entry_skip_done": True,
            "waiting_for_flat_entry": {"side_sign": 1, "signal_ts": 52 * HOUR},
        }

        with patch("okx_quant.strategies.sar_ef.decisions", return_value=[(53, 1, D("0"))]):
            state = self.run_engine(engine, config(), old_state)

        engine._place_entry_order.assert_not_called()
        self.assertNotIn("waiting_for_flat_entry", state)


if __name__ == "__main__":
    unittest.main()
