import tempfile
import unittest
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


def config(position_mode="net"):
    return StrategyConfig(
        inst_id="BTC-USDT-SWAP", bar="1H", ema_period=50, atr_period=10,
        atr_stop_multiplier=D("2"), atr_take_multiplier=D("3"), order_size=D("1"),
        trade_mode="cross", signal_mode="both", position_mode=position_mode,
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


def position(size, *, ctime="10000000"):
    return SimpleNamespace(
        inst_id="BTC-USDT-SWAP", position=D(size), pos_side="net", mgn_mode="cross",
        avg_price=D("100"), raw={"cTime": ctime},
    )


class SarLiveExecutionTest(unittest.TestCase):
    def make_engine(self, client):
        engine = StrategyEngine(client, lambda _message: None)
        engine._get_positions_with_retry = Mock(return_value=[])
        engine._get_candles_with_retry = Mock(return_value=[
            Candle(i * HOUR, D("100"), D("101"), D("99"), D("100"), D("1"), True)
            for i in range(55)
        ])
        return engine

    def test_account_position_mode_mismatch_refuses_start(self):
        client = SimpleNamespace(
            _get_account_config_cached=Mock(return_value=SimpleNamespace(position_mode="long_short_mode")),
        )
        engine = self.make_engine(client)
        with self.assertRaisesRegex(RuntimeError, "持仓模式与 OKX 账户不一致"):
            engine._run_sar_ef_locked_strategy(CREDS, config("net"), INSTRUMENT, INSTRUMENT)
        engine._get_positions_with_retry.assert_not_called()

    def test_sar_exit_order_is_submitted_reduce_only(self):
        submitted = []

        def place_simple_order(_credentials, _config, *, inst_id, side, size, ord_type,
                               pos_side, cl_ord_id, reduce_only=False):
            submitted.append(reduce_only)
            return SimpleNamespace()

        client = SimpleNamespace(place_simple_order=place_simple_order)
        engine = self.make_engine(client)
        engine._submit_order_with_recovery = Mock(side_effect=lambda *args, submit_fn, **_kwargs: submit_fn())
        engine._place_entry_order(CREDS, config(), INSTRUMENT, "sell", D("1"), None,
                                  cl_ord_id="sar-close-1", label="平仓报单")
        self.assertEqual(submitted, [True])

    def test_partial_exit_recovery_only_reduces_remaining_position(self):
        client = SimpleNamespace(
            _get_account_config_cached=Mock(return_value=SimpleNamespace(position_mode="net_mode")),
            get_pending_orders=Mock(return_value=[]),
        )
        engine = self.make_engine(client)
        exit_sizes = iter([D("1"), D("1")])
        actual_size = [D("2")]
        close_calls = []

        def place(_credentials, _config, _instrument, side, size, pos_side, *, cl_ord_id, label):
            self.assertEqual((side, pos_side, label), ("sell", None, "平仓报单"))
            close_calls.append(size)
            filled = next(exit_sizes)
            actual_size[0] -= filled
            return SimpleNamespace()

        engine._place_entry_order = Mock(side_effect=place)
        client.get_order = Mock(side_effect=lambda *_args, cl_ord_id, **_kwargs: SimpleNamespace(
            state="filled", filled_size=D("1"), avg_price=D("100"), ord_id="exit-" + cl_ord_id,
            raw={"fillTime": "10000000"},
        ))
        engine._get_positions_with_retry = Mock(side_effect=lambda *_args, **_kwargs:
            [position(actual_size[0])] if actual_size[0] > 0 else [])
        engine._stop_event = StopAfterWait()

        with tempfile.TemporaryDirectory() as directory:
            state_file = Path(directory) / "sar.json"
            state = {
                "signature": ["1H", "E", 10, "100", "cross", "net"],
                "last": 50 * HOUR,
                "exit_required": 49 * HOUR,
                "position": {"id": "entry-1", "cid": "entry-cid", "size": "2", "price": "100",
                             "side": "buy", "ts": 10_000_000, "pos_side": None},
            }
            from okx_quant import sar_live_state
            with patch.object(sar_live_state, "state_path", return_value=state_file), \
                 patch("okx_quant.strategies.sar_ef.decisions", return_value=[]):
                sar_live_state.write_state(state_file, state)
                engine._run_sar_ef_locked_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)

                engine._stop_event = StopAfterWait()
                engine._get_candles_with_retry.side_effect = lambda *_args, **_kwargs: [
                    Candle(i * HOUR, D("100"), D("101"), D("99"), D("100"), D("1"), True)
                    for i in range(55)
                ]
                # The exit recovery path runs before candles. The remaining unit is closed,
                # and the patched decision stream contains no fresh signal to reverse into.
                engine._run_sar_ef_locked_strategy(CREDS, config(), INSTRUMENT, INSTRUMENT)

            self.assertEqual(close_calls, [D("2"), D("1")])
            self.assertEqual(actual_size[0], 0)
            self.assertEqual(engine._place_entry_order.call_count, 2)
            final_state = sar_live_state.read_state(state_file)
            self.assertNotIn("position", final_state)
            self.assertNotIn("exit_required", final_state)


if __name__ == "__main__":
    unittest.main()
